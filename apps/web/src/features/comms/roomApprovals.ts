import type { ReportedError } from "../../lib/errorFormatting";
import { approvalHasDecisionCard } from "../../lib/globalCommsStream";
import type { CommsEventItem, CommsStreamEvent } from "../../types";
import {
  asRecord,
  asString,
  resolveEventTurnId,
  type TurnEventLike,
} from "./commsPayload";

type CommsApprovalStatus =
  | "pending"
  | "approved"
  | "rejected"
  | "cancelled"
  | "timed_out"
  | "blocked";

export interface CommsApprovalCardState {
  key: string;
  /** Absent on a blocked notice, which nobody can act on. */
  decisionCardId?: string;
  turnId?: string;
  targetAgentId?: string;
  status: CommsApprovalStatus;
  action?: string;
  summary: string;
  repository?: string;
  backedByInbox: boolean;
  reason?: string;
  createdAt: string;
}

export interface CommsApprovalOutcome {
  approved: boolean;
  resolution: string;
  reason?: string;
}

export interface CommsApprovalError extends ReportedError {
  /** The server no longer accepts a decision (409/404), so only a refresh is offered. */
  isConflict: boolean;
}

const BLOCKED_APPROVAL_RESOLUTION = "blocked_requires_owner_approval";

export const APPROVAL_STATUS_LABELS: Record<CommsApprovalStatus, string> = {
  pending: "Approval Required",
  approved: "Approved",
  rejected: "Rejected",
  cancelled: "Cancelled",
  timed_out: "Timed Out",
  blocked: "Blocked",
};

export const APPROVAL_STATUS_PILL_CLASSES: Record<CommsApprovalStatus, string> = {
  pending: "pill pill-blocked",
  approved: "pill pill-done",
  rejected: "pill pill-stopped",
  cancelled: "pill",
  timed_out: "pill",
  blocked: "pill pill-stopped",
};

function approvalOutcomeStatus({
  approved,
  resolution,
}: CommsApprovalOutcome): CommsApprovalStatus {
  if (approved) return "approved";
  switch (resolution) {
    case "cancelled":
    case "superseded":
      return "cancelled";
    case "timed_out":
    case "expired":
      return "timed_out";
    case BLOCKED_APPROVAL_RESOLUTION:
      return "blocked";
    default:
      return "rejected";
  }
}

function isBlockedApprovalNotice(event: TurnEventLike): boolean {
  const payload = asRecord(event.payload_json);
  return (
    event.event_type === "approval_resolved" &&
    !asString(payload.decision_card_id) &&
    payload.approved === false &&
    payload.resolution === BLOCKED_APPROVAL_RESOLUTION
  );
}

/** Whether an event can affect a card. Silent auto-approvals carry no card id. */
export function isApprovalCardEvent(event: TurnEventLike): boolean {
  return approvalHasDecisionCard(event) || isBlockedApprovalNotice(event);
}

/**
 * One card per requested approval plus one per blocked action, in request order.
 * Resolutions without a request (such as auto-approvals) are left out.
 */
export function deriveApprovalCards(
  persistedEvents: readonly CommsEventItem[],
  liveEvents: readonly CommsStreamEvent[],
  endedTurnIds: ReadonlySet<string>,
  localOutcomes: Readonly<Record<string, CommsApprovalOutcome>>,
): CommsApprovalCardState[] {
  const seenSeqs = new Set<number>();
  const events: TurnEventLike[] = [];
  for (const event of [...persistedEvents, ...liveEvents]) {
    if (!isApprovalCardEvent(event)) continue;
    if (typeof event.seq === "number") {
      if (seenSeqs.has(event.seq)) continue;
      seenSeqs.add(event.seq);
    }
    events.push(event);
  }
  events.sort(
    (a, b) =>
      (a.seq ?? Number.MAX_SAFE_INTEGER) - (b.seq ?? Number.MAX_SAFE_INTEGER),
  );

  const outcomes = new Map<string, CommsApprovalOutcome>();
  for (const event of events) {
    if (event.event_type !== "approval_resolved") continue;
    const payload = asRecord(event.payload_json);
    const cardId = asString(payload.decision_card_id);
    if (!cardId) continue;
    outcomes.set(cardId, {
      approved: payload.approved === true,
      resolution: asString(payload.resolution) ?? "",
      reason: asString(payload.reason),
    });
  }

  const cards = new Map<string, CommsApprovalCardState>();
  events.forEach((event, index) => {
    const payload = asRecord(event.payload_json);
    const base = {
      turnId: resolveEventTurnId(event),
      targetAgentId: asString(payload.target_agent_id),
      createdAt: event.created_at,
    };
    if (isBlockedApprovalNotice(event)) {
      const key = `blocked-${event.seq ?? `live-${index}`}`;
      cards.set(key, {
        ...base,
        key,
        status: "blocked",
        summary:
          asString(payload.reason) ??
          "This action needs your approval, so it was not performed.",
        backedByInbox: false,
      });
      return;
    }
    const cardId = asString(payload.decision_card_id);
    if (event.event_type !== "approval_requested" || !cardId) return;
    if (cards.has(cardId)) return;

    let outcome = outcomes.get(cardId) ?? localOutcomes[cardId];
    // A turn can end (e.g. on a server restart) without ever resolving its request.
    if (!outcome && base.turnId && endedTurnIds.has(base.turnId)) {
      outcome = {
        approved: false,
        resolution: "cancelled",
        reason: "The turn ended before a decision was made.",
      };
    }
    cards.set(cardId, {
      ...base,
      key: cardId,
      decisionCardId: cardId,
      status: outcome ? approvalOutcomeStatus(outcome) : "pending",
      action: asString(payload.action),
      summary: asString(payload.summary) ?? "No details were provided.",
      repository: asString(payload.repository),
      backedByInbox: payload.backed_by_inbox === true,
      reason: outcome?.reason,
    });
  });
  return [...cards.values()];
}

/** Ids of decision cards that already have a persisted resolution. */
export function persistedResolvedCardIds(
  persistedEvents: readonly CommsEventItem[],
): Set<string> {
  return new Set(
    persistedEvents.flatMap((event) => {
      if (event.event_type !== "approval_resolved") return [];
      return asString(asRecord(event.payload_json).decision_card_id) ?? [];
    }),
  );
}

/** The live approval events that the persisted room does not reflect yet. */
export function unpersistedApprovalEvents(
  liveEvents: readonly CommsStreamEvent[],
  persistedEvents: readonly CommsEventItem[],
): CommsStreamEvent[] {
  const persistedSeqs = new Set(persistedEvents.map((event) => event.seq));
  const maxPersistedResolvedSeqByCard = new Map<string, number>();
  for (const event of persistedEvents) {
    if (event.event_type !== "approval_resolved") continue;
    const cardId = asString(asRecord(event.payload_json).decision_card_id);
    if (!cardId) continue;
    maxPersistedResolvedSeqByCard.set(
      cardId,
      Math.max(maxPersistedResolvedSeqByCard.get(cardId) ?? -1, event.seq),
    );
  }
  const requestedCardIds = new Set(
    persistedEvents.flatMap((event) => {
      if (event.event_type !== "approval_requested") return [];
      return asString(asRecord(event.payload_json).decision_card_id) ?? [];
    }),
  );
  return liveEvents.filter((event) => {
    if (typeof event.seq === "number" && persistedSeqs.has(event.seq)) {
      return false;
    }
    const cardId = asString(asRecord(event.payload_json).decision_card_id);
    if (!cardId) return true;
    const maxResolvedSeq = maxPersistedResolvedSeqByCard.get(cardId);
    if (event.event_type === "approval_requested") {
      // A persisted resolution settles the request too; keeping it could revive the card.
      return maxResolvedSeq === undefined && !requestedCardIds.has(cardId);
    }
    // A newer resolution overrides the persisted one until a refetch catches up.
    return (
      maxResolvedSeq === undefined ||
      (typeof event.seq === "number" && event.seq > maxResolvedSeq)
    );
  });
}

export function approvalElementId(card: CommsApprovalCardState): string {
  return `approval-${card.key}`;
}
