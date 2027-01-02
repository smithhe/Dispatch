import { useEffect, useRef, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { useWorkspaceApi } from "../../api/workspace";
import type { InboxStatusFilter, OwnerDecisionCardKind } from "../../types";

/**
 * The card the owner picked, by clicking it, following its link, or answering it. Every pick
 * is a new object, which tells picking the same card again from picking nothing.
 */
export interface CardPick {
  cardId: string | null;
  /** The picked card that left the queue, when the view moved on to this one by itself. */
  insteadOf?: string;
}

/**
 * The filtered queue, the owner's pick from it, and the search for the card a `?card=` link
 * names.
 */
export function useInboxQueue(initialCardId: string | undefined) {
  const api = useWorkspaceApi();

  const [statusFilter, setStatusFilter] =
    useState<InboxStatusFilter>("pending");
  const [kindFilter, setKindFilter] = useState<OwnerDecisionCardKind | "">("");
  const [pick, setPick] = useState<CardPick>({ cardId: initialCardId ?? null });
  const selectedCardId = pick.cardId;
  // Where a `?card=` link is in choosing its starting filter: checking Pending,
  // checking All after Pending did not have it, or settled. A card that leaves
  // Pending after settling was resolved, and must not pull the view over to All.
  const [deepLink, setDeepLink] = useState<{
    cardId: string;
    phase: "pending" | "all" | "settled";
  } | null>(() =>
    initialCardId ? { cardId: initialCardId, phase: "pending" } : null,
  );
  // A failed request counts for this link and filter. A cached error does not.
  const completedLookupRef = useRef<{
    cardId: string;
    phase: InboxStatusFilter;
  } | null>(null);

  // Every new link starts over from an unfiltered Pending list.
  useEffect(() => {
    completedLookupRef.current = null;
    if (initialCardId) {
      setDeepLink({ cardId: initialCardId, phase: "pending" });
      setPick({ cardId: initialCardId });
      setStatusFilter("pending");
      setKindFilter("");
    } else {
      setDeepLink(null);
    }
  }, [initialCardId]);

  const inboxQuery = useQuery({
    queryKey: ["inbox", statusFilter, kindFilter],
    queryFn: async ({ signal }) => {
      try {
        return await api.listInbox(
          {
            status: statusFilter,
            kind: kindFilter || undefined,
          },
          signal,
        );
      } finally {
        if (initialCardId && !kindFilter && !signal.aborted) {
          completedLookupRef.current = {
            cardId: initialCardId,
            phase: statusFilter,
          };
        }
      }
    },
    staleTime: 10_000,
    retry: false,
  });

  const cards = inboxQuery.data?.cards ?? [];
  const cardsById = new Map(cards.map((c) => [c.id, c]));
  const pendingCount = inboxQuery.data?.pending_count ?? 0;
  const resolvedCount = inboxQuery.data?.resolved_count ?? 0;

  const deepLinkPhase = !initialCardId
    ? null
    : deepLink?.cardId === initialCardId
      ? deepLink.phase
      : "pending";
  const deepLinkPresent = Boolean(
    initialCardId && cardsById.has(initialCardId),
  );
  const inboxSettled = inboxQuery.isSuccess && !inboxQuery.isFetching;
  const deepLinkUndecided =
    Boolean(initialCardId) &&
    !kindFilter &&
    ((deepLinkPhase === "pending" && statusFilter === "pending") ||
      (deepLinkPhase === "all" && statusFilter === "all"));
  const lookupComplete =
    completedLookupRef.current?.cardId === initialCardId &&
    completedLookupRef.current?.phase === deepLinkPhase;
  const awaitingLink = deepLinkUndecided && selectedCardId === initialCardId;
  const linkMissing = awaitingLink && !deepLinkPresent;
  const checkAll =
    linkMissing && deepLinkPhase === "pending" && resolvedCount > 0 && inboxSettled;
  // Hold through the switch to All, but leave a fallback on screen during
  // background refreshes after a failed lookup.
  const isLocatingDeepLink =
    (linkMissing && !lookupComplete) || checkAll;

  // A link to an already-resolved card opens under All. This is decided once per
  // link, from fresh Pending and (if needed) All lists requested after the link
  // was followed.
  const refetchInbox = inboxQuery.refetch;
  useEffect(() => {
    if (!initialCardId || !deepLinkUndecided || inboxQuery.isFetching) return;
    if (!lookupComplete) {
      void refetchInbox({ cancelRefetch: false });
      return;
    }
    if (!inboxSettled) return;
    if (checkAll) {
      setDeepLink({ cardId: initialCardId, phase: "all" });
      setStatusFilter("all");
      return;
    }
    setDeepLink({ cardId: initialCardId, phase: "settled" });
  }, [
    checkAll,
    deepLinkUndecided,
    inboxQuery.isFetching,
    inboxSettled,
    initialCardId,
    lookupComplete,
    refetchInbox,
  ]);

  function settleDeepLink(cardId = initialCardId) {
    setDeepLink(cardId ? { cardId, phase: "settled" } : null);
  }

  function retryInbox() {
    if (awaitingLink) completedLookupRef.current = null;
    void refetchInbox({ cancelRefetch: false });
  }

  return {
    inboxQuery,
    cards,
    cardsById,
    pendingCount,
    resolvedCount,
    statusFilter,
    setStatusFilter,
    kindFilter,
    setKindFilter,
    pick,
    setPick,
    awaitingLink,
    isLocatingDeepLink,
    settleDeepLink,
    retryInbox,
  };
}

export type InboxQueueState = ReturnType<typeof useInboxQueue>;
