import {
  useEffect,
  useId,
  useRef,
  useState,
  type FormEvent,
  type KeyboardEvent,
  type RefObject,
} from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Link, useNavigate, useRouter } from "@tanstack/react-router";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import { ActionIcon } from "../components/ActionIcon";
import { SafeMarkdown } from "../components/SafeMarkdown";
import { formatDecisionPacket } from "../lib/decisionPacket";
import {
  conversationSource,
  conversationTarget,
  type ConversationSource,
  type ConversationTarget,
} from "../lib/inboxConversation";
import {
  formatRelativeTime,
  formatStageLabel,
  resolveProductName,
} from "../lib/format";
import type {
  InboxCardItem,
  InboxEvidenceItem,
  InboxListResponse,
  InboxResolutionAction,
  InboxStatusFilter,
  OwnerDecisionCardKind,
  TerminalOutcome,
} from "../types";

function formatCardKindLabel(kind: OwnerDecisionCardKind): string {
  switch (kind) {
    case "clarification_question":
      return "Clarification";
    case "plan_action_approval":
      return "Plan approval";
    case "infra_exact_plan_approval":
      return "Infrastructure plan";
    case "escalation_hold_resolution":
      return "Hold or escalation";
  }
}

function cardKindTone(
  kind: OwnerDecisionCardKind,
): "clarification" | "plan" | "infra" | "hold" {
  switch (kind) {
    case "clarification_question":
      return "clarification";
    case "plan_action_approval":
      return "plan";
    case "infra_exact_plan_approval":
      return "infra";
    case "escalation_hold_resolution":
      return "hold";
  }
}

function formatResolutionActionLabel(action: InboxResolutionAction): string {
  switch (action) {
    case "accept":
      return "Accepted";
    case "choose_alternative":
      return "Alternative Chosen";
    case "request_changes":
      return "Changes Requested";
    case "ask_question":
      return "Question Asked";
  }
}

interface ActionSuccess {
  message: string;
  /** Set when the resolved card came from an agent room the owner may want to open. */
  roomId?: string;
  /** The decision was saved, but the room never received it. */
  roomDeliveryFailed?: boolean;
}

/** Which reply form is open. With none open the card shows its decision buttons. */
type ReplyMode = "alternative" | "changes" | "question";

const TERMINAL_OUTCOME_CHOICES: readonly {
  id: TerminalOutcome;
  label: string;
}[] = [
  { id: "completed", label: "Completed" },
  { id: "failed", label: "Failed" },
  { id: "cancelled", label: "Cancelled" },
];

function pluralize(count: number, singular: string, plural: string): string {
  return `${count} ${count === 1 ? singular : plural}`;
}

function isQuestionEvidence(evidence: InboxEvidenceItem): boolean {
  return evidence.kind.toLowerCase() === "question";
}

function normalizeText(text: string): string {
  return text.trim().replace(/\s+/g, " ").toLowerCase();
}

/**
 * The questions an agent actually asked, minus any the title or "why you" text
 * already spells out (the server may prefix it: "Agent requested ...: <question>").
 */
function promotedQuestions(card: InboxCardItem): string[] {
  const title = normalizeText(card.title);
  const whyYou = normalizeText(card.why_you);
  const seen = new Set<string>(["", title, whyYou]);
  const questions: string[] = [];
  for (const evidence of card.evidence) {
    if (!isQuestionEvidence(evidence)) continue;
    const normalized = normalizeText(evidence.reference);
    if (seen.has(normalized) || whyYou.endsWith(`: ${normalized}`)) continue;
    seen.add(normalized);
    questions.push(evidence.reference);
  }
  return questions;
}

/** Accepting an infrastructure plan binds to these, so they are shown beside the buttons. */
function isInfraPlanCard(card: InboxCardItem): boolean {
  return card.kind === "infra_exact_plan_approval";
}

function formatTargetEnvironment(card: InboxCardItem): string | null {
  const environment = card.target_environment;
  return environment ? `${environment.name} (${environment.tier})` : null;
}

/** The rest of the queue around a card, nearest first. The later of two equally near is first. */
function neighborIds(queue: readonly string[], cardId: string): string[] {
  const index = queue.indexOf(cardId);
  if (index === -1) return [];
  return queue
    .flatMap((_, step) => [queue[index + step + 1], queue[index - step - 1]])
    .filter((id) => id !== undefined);
}

/**
 * The card the owner picked, by clicking it, following its link, or answering it. Every pick
 * is a new object, which tells picking the same card again from picking nothing.
 */
interface CardPick {
  cardId: string | null;
  /** The picked card that left the queue, when the view moved on to this one by itself. */
  insteadOf?: string;
}

/** Names what the collapsed section holds so nothing is hidden silently. */
function describeCardDetails(
  card: InboxCardItem,
  evidenceCount: number,
): string {
  const parts = ["Impact"];
  if (evidenceCount > 0) {
    parts.push(pluralize(evidenceCount, "evidence item", "evidence items"));
  }
  const followUps = card.follow_up_questions?.length ?? 0;
  if (followUps > 0) {
    parts.push(pluralize(followUps, "question asked", "questions asked"));
  }
  if (card.ticket_id) {
    parts.push("linked ticket");
  }
  if (!isInfraPlanCard(card)) {
    if (card.target_environment) parts.push("environment");
    if (card.plan_sha256) parts.push("plan digest");
  }
  return parts.join(", ");
}

function isMonospaceEvidence(kind: string): boolean {
  const normalized = kind.toLowerCase();
  return (
    normalized === "artifact" ||
    normalized === "log" ||
    normalized === "diff" ||
    normalized === "commit" ||
    normalized === "pr" ||
    normalized === "file"
  );
}

function SourceBadge({ source }: { source: ConversationSource }) {
  return (
    <span className={`decision-source is-${source}`}>
      {source === "chat" ? "Chat" : "Agent Comms"}
    </span>
  );
}

function ConversationLink({
  target,
  className,
}: {
  target: ConversationTarget;
  className: string;
}) {
  return (
    <Link
      className={className}
      to={target.surface === "chat" ? "/chat" : "/comms"}
      search={target.search}
    >
      {target.surface === "chat" ? "Open in Chat" : "Open in Comms"}
      <span aria-hidden="true">→</span>
    </Link>
  );
}

/** Points to the chat or room a question was asked in, where the owner has the context. */
function ConversationCard({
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

export function InboxView({
  initialCardId,
}: {
  initialCardId?: string;
} = {}) {
  const api = useWorkspaceApi();
  const navigate = useNavigate();
  const router = useRouter();
  const queryClient = useQueryClient();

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
  // The `?card=` id that the last completed unfiltered Pending / All request
  // was started for. Cached lists never set these, so stale or cached lists
  // cannot decide where a new link opens or lock the view onto a fallback card.
  const pendingFetchedForRef = useRef<string | null>(null);
  const allFetchedForRef = useRef<string | null>(null);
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
  const mountedRef = useRef(false);
  const viewerHeadingRef = useRef<HTMLHeadingElement | null>(null);
  const [selectedOption, setSelectedOption] = useState<string>("");
  // Separate drafts: text typed into a reply form can never become the Accept note.
  const [acceptNote, setAcceptNote] = useState<string>("");
  const [replyNote, setReplyNote] = useState<string>("");
  const [terminalOutcome, setTerminalOutcome] = useState<TerminalOutcome | "">(
    "",
  );
  const [replyMode, setReplyMode] = useState<ReplyMode | null>(null);
  const [noteOpen, setNoteOpen] = useState(false);
  const replyFormRef = useRef<HTMLFormElement | null>(null);
  const replyTriggerRefs = useRef<
    Partial<Record<ReplyMode, HTMLButtonElement | null>>
  >({});
  const fieldIdBase = useId();
  const [actionError, setActionError] = useState<string | null>(null);
  const [actionSuccess, setActionSuccess] = useState<ActionSuccess | null>(
    null,
  );

  useEffect(() => {
    mountedRef.current = true;
    return () => {
      mountedRef.current = false;
    };
  }, []);

  // Every new link starts over from an unfiltered Pending list.
  useEffect(() => {
    pendingFetchedForRef.current = null;
    allFetchedForRef.current = null;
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
      const list = await api.listInbox(
        {
          status: statusFilter,
          kind: kindFilter || undefined,
        },
        signal,
      );
      if (!kindFilter && statusFilter === "pending") {
        pendingFetchedForRef.current = initialCardId ?? null;
      } else if (!kindFilter && statusFilter === "all") {
        allFetchedForRef.current = initialCardId ?? null;
      }
      return list;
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
  // Hold the view rather than offer an unrelated card's buttons or lock onto a
  // cached fallback card while locating the link in Pending or All.
  const isLocatingDeepLink =
    deepLinkUndecided &&
    !deepLinkPresent &&
    selectedCardId === initialCardId &&
    (!inboxQuery.isError || inboxQuery.isFetching);

  // A link to an already-resolved card opens under All. This is decided once per
  // link, from fresh Pending and (if needed) All lists requested after the link
  // was followed.
  const refetchInbox = inboxQuery.refetch;
  useEffect(() => {
    if (!initialCardId || !deepLinkUndecided || !inboxSettled) return;
    if (deepLinkPhase === "pending") {
      if (pendingFetchedForRef.current !== initialCardId) {
        void refetchInbox({ cancelRefetch: false });
        return;
      }
      if (
        !deepLinkPresent &&
        resolvedCount > 0 &&
        selectedCardId === initialCardId
      ) {
        setDeepLink({ cardId: initialCardId, phase: "all" });
        setStatusFilter("all");
        return;
      }
      setDeepLink({ cardId: initialCardId, phase: "settled" });
      return;
    }
    if (deepLinkPhase === "all") {
      if (allFetchedForRef.current !== initialCardId) {
        void refetchInbox({ cancelRefetch: false });
        return;
      }
      setDeepLink({ cardId: initialCardId, phase: "settled" });
    }
  }, [
    deepLinkPhase,
    deepLinkPresent,
    deepLinkUndecided,
    inboxSettled,
    initialCardId,
    refetchInbox,
    resolvedCount,
    selectedCardId,
  ]);

  // A refetch can reorder the queue, add cards to it, or drop the one on screen. The owner
  // stays on their card while it is there, even when it only stood in for a linked card that
  // arrives later, and moves to its nearest neighbor once it is not.
  const filters = `${statusFilter}:${kindFilter}`;
  const shown =
    shownRef.current?.filters === filters ? shownRef.current : null;
  let activeCard: InboxCardItem | null = null;
  const preferredId = shown?.pick === pick ? shown.cardId : null;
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
  const activeSource = activeCard ? conversationSource(activeCard) : null;
  const activeTarget = activeCard ? conversationTarget(activeCard) : null;
  const activeQuestions = activeCard ? promotedQuestions(activeCard) : [];
  const detailEvidence =
    activeCard?.evidence.filter((ev) => !isQuestionEvidence(ev)) ?? [];
  const hasValidAlternative = Boolean(
    selectedOption && activeCard?.options.includes(selectedOption),
  );
  const activeCardIdRef = useRef<string | null>(null);
  activeCardIdRef.current = activeCard?.id ?? null;

  // Drafts belong to one card. Resetting them while rendering keeps the next card from ever
  // being on screen with them.
  const [draftsCardId, setDraftsCardId] = useState<string | null>(null);
  if (draftsCardId !== (activeCard?.id ?? null)) {
    setDraftsCardId(activeCard?.id ?? null);
    resetDrafts();
    setActionError(null);
  }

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

  // Move focus into a reply form as it opens so keyboard owners can answer at once.
  useEffect(() => {
    if (!replyMode) return;
    replyFormRef.current
      ?.querySelector<HTMLElement>("input, textarea")
      ?.focus();
  }, [replyMode]);

  /** Every reply form opens and closes blank, including the alternative picker. */
  function resetReplyDraft() {
    setReplyNote("");
    setSelectedOption("");
  }

  function resetDrafts() {
    resetReplyDraft();
    setAcceptNote("");
    setTerminalOutcome("");
    setReplyMode(null);
    setNoteOpen(false);
  }

  function toggleAcceptNote() {
    setAcceptNote("");
    setNoteOpen((open) => !open);
  }

  function openReply(mode: ReplyMode) {
    resetReplyDraft();
    setActionError(null);
    setActionSuccess(null);
    setReplyMode(mode);
  }

  function cancelReply() {
    const trigger = replyMode;
    resetReplyDraft();
    setActionError(null);
    setReplyMode(null);
    window.requestAnimationFrame(() => {
      if (trigger) {
        replyTriggerRefs.current[trigger]?.focus();
      }
    });
  }

  function handleReplyKeyDown(event: KeyboardEvent<HTMLFormElement>) {
    if (event.key === "Escape" && !event.nativeEvent.isComposing) {
      event.preventDefault();
      cancelReply();
    }
  }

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

  function settleDeepLink(cardId = initialCardId) {
    setDeepLink(cardId ? { cardId, phase: "settled" } : null);
  }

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

  return (
    <div className="inbox-page">
      <header className="inbox-header">
        <div className="inbox-header-copy">
          <span className="dash-eyebrow">Workspace</span>
          <div className="inbox-title-row">
            <h1 className="dash-hero-title">Decision Inbox</h1>
            {inboxQuery.data ? (
              <span className="inbox-count-meta">
                {pendingCount > 0 ? `${pendingCount} pending` : "All clear"}
              </span>
            ) : null}
          </div>
        </div>

        <div className="inbox-header-controls">
          <div className="segmented" role="tablist" aria-label="Inbox status">
            {(
              [
                {
                  id: "pending",
                  label: `Pending (${pendingCount})`,
                },
                {
                  id: "resolved",
                  label: `Resolved (${resolvedCount})`,
                },
                { id: "all", label: "All" },
              ] as const
            ).map((tab) => (
              <button
                key={tab.id}
                type="button"
                role="tab"
                aria-selected={statusFilter === tab.id}
                className={`segmented-btn${statusFilter === tab.id ? " active" : ""}`}
                onClick={() => {
                  // The owner's own choice of filter outranks the link's.
                  settleDeepLink();
                  setStatusFilter(tab.id);
                  setActionError(null);
                  setActionSuccess(null);
                }}
              >
                {tab.label}
              </button>
            ))}
          </div>

          <select
            className="field-select inbox-kind-select"
            aria-label="Filter by decision kind"
            value={kindFilter}
            onChange={(event) => {
              settleDeepLink();
              setKindFilter(event.target.value as OwnerDecisionCardKind | "");
            }}
          >
            <option value="">All decision types</option>
            <option value="clarification_question">Clarification</option>
            <option value="plan_action_approval">Plan approval</option>
            <option value="infra_exact_plan_approval">Infrastructure plan</option>
            <option value="escalation_hold_resolution">Hold or escalation</option>
          </select>

          <button
            type="button"
            className={`dash-action-icon${inboxQuery.isFetching ? " is-spinning" : ""}`}
            aria-label="Refresh"
            title="Refresh Decision Inbox"
            onClick={() => void inboxQuery.refetch()}
          >
            <svg
              width="14"
              height="14"
              viewBox="0 0 16 16"
              fill="none"
              aria-hidden="true"
            >
              <path
                d="M13.5 8a5.5 5.5 0 1 1-1.35-3.6M13.5 2.75v2.75h-2.75"
                stroke="currentColor"
                strokeWidth="1.45"
                strokeLinecap="round"
                strokeLinejoin="round"
              />
            </svg>
          </button>
        </div>
      </header>

      {inboxQuery.isError && inboxQuery.data ? (
        <div className="offline-banner" role="status">
          <span>
            Unable to refresh Decision Inbox from dispatch-server. Showing last
            loaded cards.
          </span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void inboxQuery.refetch()}
          >
            Retry
          </button>
        </div>
      ) : null}

      {actionSuccess ? (
        <div
          className={
            actionSuccess.roomDeliveryFailed ? "error-banner" : "success-banner"
          }
          role="status"
        >
          <span>{actionSuccess.message}</span>
          <span className="inbox-banner-actions">
            {actionSuccess.roomId ? (
              <button
                type="button"
                className="decision-link"
                onClick={() =>
                  void navigate({
                    to: "/comms",
                    search: { room: actionSuccess.roomId },
                  })
                }
              >
                Open room
              </button>
            ) : null}
            <button
              type="button"
              className="inbox-banner-dismiss"
              aria-label="Dismiss notification"
              onClick={() => setActionSuccess(null)}
            >
              ×
            </button>
          </span>
        </div>
      ) : null}

      {(inboxQuery.isLoading && !inboxQuery.data) || isLocatingDeepLink ? (
        <section className="inbox-empty-card">
          <p className="inbox-empty-sub">Loading Decision Inbox cards...</p>
        </section>
      ) : inboxQuery.isError && !inboxQuery.data ? (
        <div className="offline-banner" role="status">
          <span>
            {inboxQuery.error instanceof ApiError &&
            inboxQuery.error.status === 401
              ? "Owner sign-in is required to view the Decision Inbox."
              : "Unable to load Decision Inbox from dispatch-server."}
          </span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void inboxQuery.refetch()}
          >
            Retry
          </button>
        </div>
      ) : cards.length === 0 ? (
        <section className="inbox-empty-card">
          <div className="inbox-empty-icon" aria-hidden="true">
            <svg width="20" height="20" viewBox="0 0 20 20" fill="none">
              <path
                d="M5 10.5l3.2 3.2L15 7"
                stroke="currentColor"
                strokeWidth="1.75"
                strokeLinecap="round"
                strokeLinejoin="round"
              />
            </svg>
          </div>
          <h2
            ref={viewerHeadingRef}
            tabIndex={-1}
            className="inbox-empty-title"
          >
            Inbox Zero
          </h2>
          <p className="inbox-empty-sub">
            No {statusFilter === "all" ? "" : `${statusFilter} `}decision cards
            require your attention right now.
          </p>
        </section>
      ) : (
        <div className="inbox-split">
          {/* Left queue list */}
          <div
            className="inbox-queue"
            role="listbox"
            aria-label="Decision cards queue"
          >
            {cards.map((card) => {
              const isSelected = activeCard?.id === card.id;
              const source = conversationSource(card);
              return (
                <button
                  key={card.id}
                  type="button"
                  role="option"
                  aria-selected={isSelected}
                  className={`inbox-queue-item${isSelected ? " active" : ""}`}
                  onClick={() => {
                    setPick({ cardId: card.id });
                    setActionError(null);
                    setActionSuccess(null);
                  }}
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

          {/* Each card gets a viewer of its own. A press that started on one card's button
              can then never end as a click on the button that takes its place. */}
          {activeCard && activeSource ? (
            <ConversationCard
              key={activeCard.id}
              card={activeCard}
              source={activeSource}
              questions={activeQuestions}
              headingRef={viewerHeadingRef}
            />
          ) : null}

          {/* Decision card: the question, the recommendation with its buttons, then everything else */}
          {activeCard && !activeSource ? (
            <section
              key={activeCard.id}
              className="inbox-viewer decision-card"
              aria-label={`Decision Card: ${activeCard.title}`}
            >
              <header className="inbox-viewer-head">
                <div className="decision-byline">
                  <span
                    className={`decision-kind is-${cardKindTone(activeCard.kind)}`}
                  >
                    {formatCardKindLabel(activeCard.kind)}
                  </span>
                  {activeCard.requested_by_name ? (
                    <span>from {activeCard.requested_by_name}</span>
                  ) : null}
                  <span>{formatRelativeTime(activeCard.created_at)}</span>
                  {activeCard.target_environment?.tier === "production" ? (
                    <span className="decision-production">
                      Affects production
                    </span>
                  ) : null}
                </div>
                {activeTarget ? (
                  <ConversationLink
                    target={activeTarget}
                    className="header-action"
                  />
                ) : null}
              </header>

              <div className="decision-question">
                <h2
                  ref={viewerHeadingRef}
                  tabIndex={-1}
                  className="decision-title"
                >
                  {activeCard.title}
                </h2>
                {activeQuestions.map((question) => (
                  <SafeMarkdown
                    key={question}
                    className="decision-asked"
                    content={formatDecisionPacket(question)}
                  />
                ))}
                <SafeMarkdown
                  className="decision-summary"
                  content={formatDecisionPacket(activeCard.why_you)}
                />
              </div>

              <div
                className={`decision-slip${
                  activeCard.is_unknown_outcome_hold ? " is-hold" : ""
                }`}
              >
                <div className="decision-recommendation">
                  <h3 className="decision-recommendation-label">
                    Recommended approach
                  </h3>
                  <p>{activeCard.recommendation}</p>
                </div>

                {isInfraPlanCard(activeCard) ? (
                  <dl
                    className="decision-facts decision-plan-target"
                    aria-label="Plan being approved"
                  >
                    <div>
                      <dt>Environment</dt>
                      <dd>
                        {formatTargetEnvironment(activeCard) ?? "Not specified"}
                      </dd>
                    </div>
                    <div>
                      <dt>Plan SHA-256</dt>
                      <dd>
                        {activeCard.plan_sha256 ? (
                          <code className="mono-ref">
                            {activeCard.plan_sha256}
                          </code>
                        ) : (
                          "Not specified"
                        )}
                      </dd>
                    </div>
                  </dl>
                ) : null}

                {activeCard.status === "resolved" && activeCard.resolution ? (
                  <div
                    className="decision-resolution"
                    aria-label="Resolution summary"
                  >
                    <div className="decision-resolution-head">
                      <span className="decision-resolution-action">
                        <ActionIcon name="check" />
                        {formatResolutionActionLabel(
                          activeCard.resolution.action,
                        )}
                      </span>
                      {activeCard.resolution.resolved_by ? (
                        <span className="decision-resolution-by">
                          by {activeCard.resolution.resolved_by}
                          {activeCard.resolution.resolved_at
                            ? `, ${formatRelativeTime(activeCard.resolution.resolved_at)}`
                            : ""}
                        </span>
                      ) : null}
                    </div>
                    <p>{activeCard.resolution.summary}</p>
                  </div>
                ) : replyMode ? (
                  <form
                    ref={replyFormRef}
                    className="decision-reply"
                    aria-label={
                      replyMode === "alternative"
                        ? "Choose alternative"
                        : replyMode === "changes"
                          ? "Request changes"
                          : "Ask a question"
                    }
                    onSubmit={handleReplySubmit}
                    onKeyDown={handleReplyKeyDown}
                  >
                    {replyMode === "alternative" ? (
                      <fieldset className="decision-choices">
                        <legend>Choose a different approach</legend>
                        {activeCard.options.map((opt) => (
                          <label key={opt} className="decision-choice">
                            <input
                              type="radio"
                              name={`${fieldIdBase}-alternative`}
                              value={opt}
                              checked={selectedOption === opt}
                              onChange={() => setSelectedOption(opt)}
                            />
                            <span>{opt}</span>
                          </label>
                        ))}
                      </fieldset>
                    ) : null}

                    <div className="decision-field">
                      <label htmlFor={`${fieldIdBase}-reply`}>
                        {replyMode === "alternative"
                          ? "Note (optional)"
                          : replyMode === "changes"
                            ? "What should change?"
                            : "What do you want to know?"}
                      </label>
                      <textarea
                        id={`${fieldIdBase}-reply`}
                        className="field-textarea inbox-note-input"
                        rows={replyMode === "alternative" ? 2 : 3}
                        value={replyNote}
                        onChange={(event) => setReplyNote(event.target.value)}
                      />
                      {replyMode === "question" ? (
                        <p className="decision-field-hint">
                          The card stays pending until you decide.
                        </p>
                      ) : null}
                    </div>

                    {actionError ? (
                      <div className="form-error" role="alert">
                        {actionError}
                      </div>
                    ) : null}

                    <div className="decision-actions">
                      <button
                        type="submit"
                        className="decision-btn is-primary"
                        disabled={
                          resolveMutation.isPending ||
                          (replyMode === "alternative" && !hasValidAlternative)
                        }
                      >
                        {replyMode === "alternative"
                          ? "Submit alternative"
                          : replyMode === "changes"
                            ? "Send change request"
                            : "Send question"}
                      </button>
                      <button
                        type="button"
                        className="decision-btn"
                        onClick={cancelReply}
                      >
                        Cancel
                      </button>
                    </div>
                  </form>
                ) : (
                  <div className="decision-reply">
                    {activeCard.is_unknown_outcome_hold ? (
                      <fieldset className="decision-choices is-inline">
                        <legend>
                          Confirmed terminal outcome (required to reconcile
                          hold)
                        </legend>
                        {TERMINAL_OUTCOME_CHOICES.map((choice) => (
                          <label key={choice.id} className="decision-choice">
                            <input
                              type="radio"
                              name={`${fieldIdBase}-outcome`}
                              value={choice.id}
                              checked={terminalOutcome === choice.id}
                              onChange={() => setTerminalOutcome(choice.id)}
                            />
                            <span>{choice.label}</span>
                          </label>
                        ))}
                      </fieldset>
                    ) : null}

                    {noteOpen ? (
                      <div className="decision-field">
                        <label htmlFor={`${fieldIdBase}-note`}>
                          Note (optional)
                        </label>
                        <textarea
                          id={`${fieldIdBase}-note`}
                          className="field-textarea inbox-note-input"
                          rows={2}
                          autoFocus
                          value={acceptNote}
                          onChange={(event) =>
                            setAcceptNote(event.target.value)
                          }
                        />
                      </div>
                    ) : null}

                    {actionError ? (
                      <div className="form-error" role="alert">
                        {actionError}
                      </div>
                    ) : null}

                    <div className="decision-actions">
                      <button
                        type="button"
                        className="decision-btn is-primary"
                        disabled={
                          resolveMutation.isPending ||
                          (activeCard.is_unknown_outcome_hold &&
                            !terminalOutcome)
                        }
                        onClick={() => submitAction("accept")}
                      >
                        <ActionIcon name="check" />
                        {activeCard.is_unknown_outcome_hold
                          ? "Reconcile Hold"
                          : "Accept"}
                      </button>
                      {!activeCard.is_unknown_outcome_hold &&
                      activeCard.options.length > 0 ? (
                        <button
                          ref={(el) => {
                            replyTriggerRefs.current.alternative = el;
                          }}
                          type="button"
                          className="decision-btn"
                          disabled={resolveMutation.isPending}
                          onClick={() => openReply("alternative")}
                        >
                          Choose alternative
                        </button>
                      ) : null}
                      {!activeCard.is_unknown_outcome_hold ? (
                        <button
                          ref={(el) => {
                            replyTriggerRefs.current.changes = el;
                          }}
                          type="button"
                          className="decision-btn"
                          disabled={resolveMutation.isPending}
                          onClick={() => openReply("changes")}
                        >
                          Request changes
                        </button>
                      ) : null}
                      <button
                        ref={(el) => {
                          replyTriggerRefs.current.question = el;
                        }}
                        type="button"
                        className="decision-btn"
                        disabled={resolveMutation.isPending}
                        onClick={() => openReply("question")}
                      >
                        Ask a question
                      </button>
                      <button
                        type="button"
                        className="decision-note-toggle"
                        aria-expanded={noteOpen}
                        onClick={toggleAcceptNote}
                      >
                        {noteOpen ? "Remove note" : "Add a note"}
                      </button>
                    </div>
                  </div>
                )}
              </div>

              <details className="decision-details">
                <summary>
                  <ActionIcon name="chevron" />
                  <span className="decision-details-title">
                    Details and context
                  </span>
                  <span className="decision-details-hint">
                    {describeCardDetails(activeCard, detailEvidence.length)}
                  </span>
                </summary>
                <dl className="decision-facts">
                  <div>
                    <dt>Impact</dt>
                    <dd>{activeCard.impact}</dd>
                  </div>
                  <div>
                    <dt>After you answer</dt>
                    <dd>{activeCard.after_your_answer}</dd>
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
                  {activeCard.follow_up_questions &&
                  activeCard.follow_up_questions.length > 0 ? (
                    <div>
                      <dt>Questions asked</dt>
                      <dd>
                        <ul
                          className="decision-evidence"
                          aria-label="Follow-up questions"
                        >
                          {activeCard.follow_up_questions.map((fq, idx) => (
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
                  {activeCard.ticket_id ? (
                    <div>
                      <dt>Ticket</dt>
                      <dd>
                        <button
                          type="button"
                          className="decision-link"
                          onClick={() =>
                            void navigate({
                              to: "/board",
                              search: { ticket: activeCard.ticket_id },
                            })
                          }
                        >
                          {activeCard.ticket_title ?? activeCard.ticket_id}
                        </button>
                        {activeCard.ticket_stage ? (
                          <span className="decision-fact-aside">
                            {formatStageLabel(activeCard.ticket_stage)}
                          </span>
                        ) : null}
                      </dd>
                    </div>
                  ) : null}
                  {activeCard.project_id ? (
                    <div>
                      <dt>Project</dt>
                      <dd>
                        <button
                          type="button"
                          className="decision-link"
                          onClick={() =>
                            void navigate({
                              to: "/board",
                              search: { projectId: activeCard.project_id },
                            })
                          }
                        >
                          {activeCard.project_title ?? activeCard.project_id}
                        </button>
                      </dd>
                    </div>
                  ) : null}
                  <div>
                    <dt>Product</dt>
                    <dd>
                      {resolveProductName(
                        activeCard.product_id,
                        activeCard.product_name,
                      )}
                    </dd>
                  </div>
                  {activeCard.repository ? (
                    <div>
                      <dt>Repository</dt>
                      <dd>
                        <code className="mono-ref">{activeCard.repository}</code>
                      </dd>
                    </div>
                  ) : null}
                  {!isInfraPlanCard(activeCard) &&
                  activeCard.target_environment ? (
                    <div>
                      <dt>Environment</dt>
                      <dd>{formatTargetEnvironment(activeCard)}</dd>
                    </div>
                  ) : null}
                  {!isInfraPlanCard(activeCard) && activeCard.plan_sha256 ? (
                    <div>
                      <dt>Plan SHA-256</dt>
                      <dd>
                        <code className="mono-ref">
                          {activeCard.plan_sha256}
                        </code>
                      </dd>
                    </div>
                  ) : null}
                  <div>
                    <dt>Card ID</dt>
                    <dd>
                      <code className="mono-ref">{activeCard.id}</code>
                    </dd>
                  </div>
                </dl>
              </details>
            </section>
          ) : null}
        </div>
      )}
    </div>
  );
}
