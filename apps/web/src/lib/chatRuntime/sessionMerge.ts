import type { AgentChatSessionSummary, OrgChatStreamEvent } from "../../types";
import { sessionNeedsInput } from "./sessionBuckets";

/**
 * Monotonically merges an incoming `OrgChatStreamEvent` with a prior cached stream event
 * for the same session using strict sequence ordering and strict timestamp tie-breaking.
 * An older-seq event can never overwrite `needs_attention` or `snoozed_until`.
 */
export function mergeOrgStreamEvent(
  prev: OrgChatStreamEvent | undefined,
  next: OrgChatStreamEvent,
): OrgChatStreamEvent {
  if (!prev) {
    return next;
  }
  const prevTs = Date.parse(prev.timestamp);
  const nextTs = Date.parse(next.timestamp);
  const nextSeq = Math.max(prev.latest_event_seq, next.latest_event_seq);
  const nextRead = Math.max(prev.last_read_seq, next.last_read_seq);
  const nextRegressesSeq =
    next.latest_event_seq < prev.latest_event_seq ||
    next.last_read_seq < prev.last_read_seq;
  const nextAdvancesSeq =
    !nextRegressesSeq &&
    (next.latest_event_seq > prev.latest_event_seq ||
      next.last_read_seq > prev.last_read_seq);
  const equalSeq =
    next.latest_event_seq === prev.latest_event_seq &&
    next.last_read_seq === prev.last_read_seq;
  const nextStrictlyNewerTs =
    !Number.isNaN(nextTs) && (Number.isNaN(prevTs) || nextTs > prevTs);

  if (nextAdvancesSeq || (equalSeq && nextStrictlyNewerTs)) {
    const unread = Math.max(0, nextSeq - nextRead);
    return {
      ...next,
      latest_event_seq: nextSeq,
      last_read_seq: nextRead,
      unread_count: unread,
    };
  }

  // If `next` advances one sequence while regressing the other (out-of-order mix),
  // preserve `prev`'s metadata while monotonically advancing both cursors.
  if (
    next.latest_event_seq > prev.latest_event_seq ||
    next.last_read_seq > prev.last_read_seq
  ) {
    return {
      ...prev,
      latest_event_seq: nextSeq,
      last_read_seq: nextRead,
      unread_count: Math.max(0, nextSeq - nextRead),
    };
  }

  return prev;
}

/**
 * Monotonically reconciles a live `OrgChatStreamEvent` onto a fetched `AgentChatSessionSummary`
 * using strict sequence ordering and timestamp guards (never local wall clock).
 */
export function reconcileOrgChatEvent(
  session: AgentChatSessionSummary,
  event: OrgChatStreamEvent | undefined,
): AgentChatSessionSummary {
  if (!event || session.id !== event.session_id) {
    return session;
  }
  const baseLatest = session.latest_event_seq ?? 0;
  const baseRead = session.last_read_seq ?? 0;
  const baseUpdatedMs = Date.parse(session.updated_at);
  const eventTsMs = Date.parse(event.timestamp);

  const eventRegressesSeq =
    event.latest_event_seq < baseLatest || event.last_read_seq < baseRead;
  const eventAdvancesSeq =
    !eventRegressesSeq &&
    (event.latest_event_seq > baseLatest || event.last_read_seq > baseRead);
  const equalSeq =
    event.latest_event_seq === baseLatest && event.last_read_seq === baseRead;
  const tsAtLeastAsFresh =
    !Number.isNaN(eventTsMs) &&
    (Number.isNaN(baseUpdatedMs) || eventTsMs >= baseUpdatedMs);
  const tsStrictlyNewer =
    !Number.isNaN(eventTsMs) &&
    (Number.isNaN(baseUpdatedMs) || eventTsMs > baseUpdatedMs);

  const mergedLatest = Math.max(baseLatest, event.latest_event_seq);
  const mergedRead = Math.max(baseRead, event.last_read_seq);
  const unreadCount = Math.max(0, mergedLatest - mergedRead);

  if (eventAdvancesSeq) {
    return {
      ...session,
      latest_event_seq: mergedLatest,
      last_read_seq: mergedRead,
      unread_count: unreadCount,
      needs_attention: tsAtLeastAsFresh
        ? event.needs_attention
        : session.needs_attention,
      pending_approval_count: tsAtLeastAsFresh
        ? (event.pending_approval_count ?? session.pending_approval_count ?? 0)
        : (session.pending_approval_count ?? 0),
      pending_question_count: tsAtLeastAsFresh
        ? (event.pending_question_count ?? session.pending_question_count ?? 0)
        : (session.pending_question_count ?? 0),
      snoozed_until: tsAtLeastAsFresh
        ? event.snoozed_until
        : session.snoozed_until,
    };
  }

  if (equalSeq && tsStrictlyNewer) {
    return {
      ...session,
      latest_event_seq: mergedLatest,
      last_read_seq: mergedRead,
      unread_count: unreadCount,
      needs_attention: event.needs_attention,
      pending_approval_count:
        event.pending_approval_count ?? session.pending_approval_count ?? 0,
      pending_question_count:
        event.pending_question_count ?? session.pending_question_count ?? 0,
      snoozed_until: event.snoozed_until,
    };
  }

  // Split sequence advancement (one cursor newer, other regressed): monotonically advance cursors only.
  if (event.latest_event_seq > baseLatest || event.last_read_seq > baseRead) {
    return {
      ...session,
      latest_event_seq: mergedLatest,
      last_read_seq: mergedRead,
      unread_count: unreadCount,
    };
  }

  return session;
}

/**
 * Monotonically merges an HTTP session mutation/read response onto a cached
 * `AgentChatSessionSummary`, preserving higher `latest_event_seq` / `last_read_seq`
 * cursors, fresher metadata (`updated_at` / sequence tie-break), and `needs_attention`
 * symmetrically across sequence/timestamp skew.
 */
export function mergeSessionSummary(
  prev: AgentChatSessionSummary,
  incoming: AgentChatSessionSummary,
): AgentChatSessionSummary {
  const prevLatest = prev.latest_event_seq ?? 0;
  const incLatest = incoming.latest_event_seq ?? 0;
  const prevRead = prev.last_read_seq ?? 0;
  const incRead = incoming.last_read_seq ?? 0;
  const nextLatest = Math.max(prevLatest, incLatest);
  const nextRead = Math.max(prevRead, incRead);
  const nextUnread = Math.max(0, nextLatest - nextRead);
  const prevUpdatedMs = Date.parse(prev.updated_at);
  const incUpdatedMs = Date.parse(incoming.updated_at);
  const prevMetaIsNewer =
    !Number.isNaN(prevUpdatedMs) &&
    (Number.isNaN(incUpdatedMs) || prevUpdatedMs > incUpdatedMs);
  const incMetaIsNewer =
    !Number.isNaN(incUpdatedMs) &&
    (Number.isNaN(prevUpdatedMs) || incUpdatedMs > prevUpdatedMs);
  const prevSeqAhead = prevLatest > incLatest || prevRead > incRead;
  const prevIsFresher = prevMetaIsNewer || (!incMetaIsNewer && prevSeqAhead);
  const base = prevIsFresher ? prev : incoming;
  const isSkewed =
    (prevIsFresher && incLatest > prevLatest) ||
    (!prevIsFresher && prevLatest > incLatest);

  const mergePendingCount = (prevCount = 0, incomingCount = 0) =>
    isSkewed
      ? Math.max(prevCount, incomingCount)
      : prevIsFresher
        ? prevCount
        : incomingCount;
  const pendingCounts = {
    pending_approval_count: mergePendingCount(
      prev.pending_approval_count,
      incoming.pending_approval_count,
    ),
    pending_question_count: mergePendingCount(
      prev.pending_question_count,
      incoming.pending_question_count,
    ),
  };

  const baseAttention = isSkewed
    ? Boolean(prev.needs_attention) || Boolean(incoming.needs_attention)
    : prevIsFresher
      ? prev.needs_attention
      : incoming.needs_attention;
  const nextAttention = sessionNeedsInput(pendingCounts) ? true : baseAttention;

  return {
    ...base,
    latest_event_seq: nextLatest,
    last_read_seq: nextRead,
    unread_count: nextUnread,
    needs_attention: nextAttention,
    ...pendingCounts,
  };
}
