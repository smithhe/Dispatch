import { useEffect, useRef, type FormEvent } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useNavigate, useRouter } from "@tanstack/react-router";
import { ApiError } from "../../api/client";
import { useWorkspaceApi } from "../../api/workspace";
import type {
  InboxCardItem,
  InboxListResponse,
  InboxResolutionAction,
  TerminalOutcome,
} from "../../types";
import { formatResolutionActionLabel } from "./inboxCard";
import type { ActiveInboxCardState } from "./useActiveInboxCard";
import type { DecisionDraftsState } from "./useDecisionDrafts";
import type { InboxQueueState } from "./useInboxQueue";

/**
 * Submits the owner's decision. Call this from the view rather than a card: an answer in flight
 * has to outlive its card leaving the screen.
 */
export function useResolveDecision({
  initialCardId,
  queue,
  active,
  drafts,
}: {
  initialCardId: string | undefined;
  queue: InboxQueueState;
  active: ActiveInboxCardState;
  drafts: DecisionDraftsState;
}) {
  const api = useWorkspaceApi();
  const navigate = useNavigate();
  const router = useRouter();
  const queryClient = useQueryClient();
  const { statusFilter, pick, setPick, settleDeepLink } = queue;
  const selectedCardId = pick.cardId;
  const { activeCard, activeCardIdRef, focusAfterCardRef } = active;
  const {
    selectedOption,
    hasValidAlternative,
    acceptNote,
    replyNote,
    terminalOutcome,
    replyMode,
    setActionError,
    setActionSuccess,
    resetDrafts,
  } = drafts;

  const mountedRef = useRef(false);

  useEffect(() => {
    mountedRef.current = true;
    return () => {
      mountedRef.current = false;
    };
  }, []);

  function handleReplySubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    switch (replyMode) {
      case "alternative":
        submitAction("choose_alternative");
        return;
      case "changes":
        submitAction("request_changes");
        return;
      case "question":
        submitAction("ask_question");
        return;
      case null:
        return;
    }
  }

  /**
   * Takes a resolved card out of the Pending list at once instead of leaving it
   * there until the refetch lands. The view then moves on to its neighbor.
   */
  function retireResolvedCard(resolved: InboxCardItem) {
    // Submitting picks the card, so any other pick is the owner's own, unless a refetch has
    // dropped the card already.
    if (
      statusFilter === "pending" &&
      (selectedCardId === resolved.id || pick.insteadOf === resolved.id)
    ) {
      focusAfterCardRef.current = resolved.id;
    }
    for (const [queryKey, data] of queryClient.getQueriesData<InboxListResponse>(
      { queryKey: ["inbox", "pending"] },
    )) {
      if (!data?.cards.some((c) => c.id === resolved.id)) continue;
      queryClient.setQueryData<InboxListResponse>(queryKey, {
        ...data,
        cards: data.cards.filter((c) => c.id !== resolved.id),
        total: Math.max(0, data.total - 1),
        pending_count: Math.max(0, data.pending_count - 1),
        resolved_count: data.resolved_count + 1,
      });
    }
    // The owner may have left, or followed another link, while this was in flight.
    const { pathname, search } = router.latestLocation;
    if (
      mountedRef.current &&
      pathname === "/inbox" &&
      (search as { card?: string }).card === resolved.id
    ) {
      void navigate({ to: "/inbox", search: {}, replace: true });
    }
  }

  const resolveMutation = useMutation({
    mutationFn: (payload: {
      cardId: string;
      action: InboxResolutionAction;
      selected_option?: string;
      note?: string;
      terminal_outcome?: TerminalOutcome;
    }) =>
      api.resolveInboxCard(payload.cardId, {
        action: payload.action,
        selected_option: payload.selected_option,
        note: payload.note,
        terminal_outcome: payload.terminal_outcome,
      }),
    onSuccess: (res, variables) => {
      if (activeCardIdRef.current === variables.cardId) {
        setActionError(null);
        resetDrafts();
      }
      if (res.card.status === "pending") {
        setActionSuccess({
          message:
            "Follow-up question recorded — card remains pending in your Decision Inbox.",
        });
      } else {
        const extras: string[] = [];
        if (res.answered_questions > 0) {
          extras.push(`${res.answered_questions} linked question(s) answered`);
        }
        if (res.ticket_unblocked) {
          extras.push("blocked ticket restored to prior stage");
        }
        const roomId = res.card.comms_room_id;
        // Omitted by older servers, so only an explicit `false` is a failure.
        const roomDeliveryFailed =
          Boolean(roomId) && res.comms_room_delivered === false;
        let roomMessage = "";
        if (roomDeliveryFailed) {
          roomMessage =
            " The answer could not be delivered to the room automatically. Open the room to post your update or resume manually.";
        } else if (roomId) {
          roomMessage = " Your answer was sent back to the room.";
        }
        setActionSuccess({
          message: `Decision recorded (${formatResolutionActionLabel(res.card.resolution?.action ?? variables.action)})${extras.length > 0 ? ` — ${extras.join(", ")}` : ""}.${roomMessage}`,
          roomId,
          roomDeliveryFailed,
        });
        retireResolvedCard(res.card);
      }
      void queryClient.invalidateQueries({ queryKey: ["inbox"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
      void queryClient.invalidateQueries({ queryKey: ["tickets"] });
    },
    onError: (err, variables) => {
      if (activeCardIdRef.current !== variables.cardId) {
        return;
      }
      setActionSuccess(null);
      setActionError(
        err instanceof ApiError
          ? err.message
          : "Unable to submit decision right now.",
      );
    },
  });

  type ResolvePayload = Parameters<typeof resolveMutation.mutate>[0];

  function submitResolution(
    card: InboxCardItem,
    payload: Omit<ResolvePayload, "cardId">,
  ) {
    setPick({ cardId: card.id });
    // Once answered here, its leaving Pending must not open All.
    if (card.id === initialCardId) settleDeepLink(card.id);
    resolveMutation.mutate({ cardId: card.id, ...payload });
  }

  function submitAction(action: InboxResolutionAction) {
    if (!activeCard) return;
    setActionError(null);
    setActionSuccess(null);

    const trimmedNote = (action === "accept" ? acceptNote : replyNote).trim();
    if (action === "choose_alternative") {
      if (activeCard.is_unknown_outcome_hold) {
        setActionError(
          "Unknown-outcome holds require explicit terminal reconciliation or a follow-up question.",
        );
        return;
      }
      if (!hasValidAlternative) {
        setActionError("Select an alternative before submitting.");
        return;
      }
      submitResolution(activeCard, {
        action,
        selected_option: selectedOption,
        note: trimmedNote || undefined,
      });
      return;
    }

    if (
      (action === "request_changes" || action === "ask_question") &&
      trimmedNote.length === 0
    ) {
      setActionError(
        action === "request_changes"
          ? "Describe the changes you want before sending."
          : "Enter your question before sending it.",
      );
      return;
    }

    if (action === "request_changes" && activeCard.is_unknown_outcome_hold) {
      setActionError(
        "Use Ask a question for a non-terminal follow-up, or confirm a terminal outcome to reconcile this hold.",
      );
      return;
    }

    if (action === "accept" && activeCard.is_unknown_outcome_hold) {
      if (!terminalOutcome) {
        setActionError(
          "Select the confirmed terminal outcome (Completed, Failed, or Cancelled) before reconciling this hold.",
        );
        return;
      }
      submitResolution(activeCard, {
        action,
        note: trimmedNote || undefined,
        terminal_outcome: terminalOutcome,
      });
      return;
    }

    submitResolution(activeCard, {
      action,
      note: trimmedNote || undefined,
    });
  }

  return {
    isResolving: resolveMutation.isPending,
    submitAction,
    handleReplySubmit,
  };
}

export type ResolveDecisionState = ReturnType<typeof useResolveDecision>;
