import { ApiError } from "../api/client";
import { ConversationCard } from "../features/inbox/ConversationCard";
import { DecisionCard } from "../features/inbox/DecisionCard";
import { InboxActionBanner } from "../features/inbox/InboxActionBanner";
import { promotedQuestions } from "../features/inbox/inboxCard";
import { InboxHeader } from "../features/inbox/InboxHeader";
import { InboxQueueList } from "../features/inbox/InboxQueueList";
import { useActiveInboxCard } from "../features/inbox/useActiveInboxCard";
import { useDecisionDrafts } from "../features/inbox/useDecisionDrafts";
import { useInboxQueue } from "../features/inbox/useInboxQueue";
import { useResolveDecision } from "../features/inbox/useResolveDecision";
import { conversationSource } from "../lib/inboxConversation";
import type { InboxStatusFilter, OwnerDecisionCardKind } from "../types";

export function InboxView({
  initialCardId,
}: {
  initialCardId?: string;
} = {}) {
  const queue = useInboxQueue(initialCardId);
  const {
    inboxQuery,
    cards,
    pendingCount,
    resolvedCount,
    statusFilter,
    setStatusFilter,
    kindFilter,
    setKindFilter,
    setPick,
    isLocatingDeepLink,
    settleDeepLink,
    retryInbox,
  } = queue;
  const active = useActiveInboxCard(queue);
  const { activeCard, viewerHeadingRef } = active;
  const drafts = useDecisionDrafts(activeCard);
  const { setActionError, actionSuccess, setActionSuccess } = drafts;
  const decision = useResolveDecision({ initialCardId, queue, active, drafts });

  const activeSource = activeCard ? conversationSource(activeCard) : null;
  const activeQuestions = activeCard ? promotedQuestions(activeCard) : [];

  function handleStatusFilterChange(status: InboxStatusFilter) {
    // The owner's own choice of filter outranks the link's.
    settleDeepLink();
    setStatusFilter(status);
    setActionError(null);
    setActionSuccess(null);
  }

  function handleKindFilterChange(kind: OwnerDecisionCardKind | "") {
    settleDeepLink();
    setKindFilter(kind);
  }

  function handleSelectCard(cardId: string) {
    setPick({ cardId });
    setActionError(null);
    setActionSuccess(null);
  }

  return (
    <div className="inbox-page">
      <InboxHeader
        isLoaded={Boolean(inboxQuery.data)}
        isFetching={inboxQuery.isFetching}
        pendingCount={pendingCount}
        resolvedCount={resolvedCount}
        statusFilter={statusFilter}
        kindFilter={kindFilter}
        onStatusFilterChange={handleStatusFilterChange}
        onKindFilterChange={handleKindFilterChange}
        onRefresh={() => void inboxQuery.refetch()}
      />

      {inboxQuery.isError && inboxQuery.data ? (
        <div className="offline-banner" role="status">
          <span>
            Unable to refresh Decision Inbox from dispatch-server. Showing last
            loaded cards.
          </span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={retryInbox}
          >
            Retry
          </button>
        </div>
      ) : null}

      {actionSuccess ? (
        <InboxActionBanner
          actionSuccess={actionSuccess}
          onDismiss={() => setActionSuccess(null)}
        />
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
          <InboxQueueList
            cards={cards}
            activeCardId={activeCard?.id}
            onSelectCard={handleSelectCard}
          />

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

          {activeCard && !activeSource ? (
            <DecisionCard
              key={activeCard.id}
              card={activeCard}
              questions={activeQuestions}
              headingRef={viewerHeadingRef}
              drafts={drafts}
              decision={decision}
            />
          ) : null}
        </div>
      )}
    </div>
  );
}
