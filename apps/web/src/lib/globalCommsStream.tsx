import { createContext, useContext } from "react";
import type { ChatStreamState } from "../api/client";
import type { CommsRoomSummary, CommsStreamEvent } from "../types";
import { createStreamGreeting } from "./streamGreeting";

export interface CommsStreamListener {
  /** `isLagRecovery` marks a snapshot sent because the server dropped events. */
  onEvent?: (event: CommsStreamEvent, isLagRecovery?: boolean) => void;
  onStateChange?: (state: ChatStreamState) => void;
}

export interface GlobalCommsStreamContextValue {
  streamState: ChatStreamState;
  /**
   * Replays the current connection state and the latest snapshot of each room, then
   * delivers live events. Returns the unsubscribe function.
   */
  subscribe: (listener: CommsStreamListener) => () => void;
  scheduleRoomsRefresh: ScheduleRoomsRefresh;
}

/**
 * Coalesces refetches of every `["comms-rooms"]` query. Pass `skipRefused` when nothing is
 * known to have changed, as when the stream opens: lists that were refused for good are then
 * left alone.
 */
export type ScheduleRoomsRefresh = (options?: { skipRefused?: boolean }) => void;

/** `null` outside `ShellLayout`, where a view has to open its own stream. */
export const GlobalCommsStreamContext =
  createContext<GlobalCommsStreamContextValue | null>(null);

export function useGlobalCommsStream(): GlobalCommsStreamContextValue | null {
  return useContext(GlobalCommsStreamContext);
}

/** The room carried by a `room_snapshot` event, if it is well formed. */
export function snapshotRoom(event: CommsStreamEvent): CommsRoomSummary | null {
  if (event.event_type !== "room_snapshot") return null;
  const room = (event.payload_json as { room?: Partial<CommsRoomSummary> } | null)
    ?.room;
  return typeof room?.id === "string" &&
    typeof room.title === "string" &&
    typeof room.status === "string" &&
    Array.isArray(room.participants)
    ? (room as CommsRoomSummary)
    : null;
}

/**
 * Whether an approval event names the card the owner decides on. Silent auto-approvals
 * name none, and change nothing the owner has to act on.
 */
export function approvalHasDecisionCard(
  event: Pick<CommsStreamEvent, "event_type" | "payload_json">,
): boolean {
  if (
    event.event_type !== "approval_requested" &&
    event.event_type !== "approval_resolved"
  ) {
    return false;
  }
  const cardId = (event.payload_json as { decision_card_id?: unknown } | null)
    ?.decision_card_id;
  return typeof cardId === "string" && cardId.trim().length > 0;
}

/**
 * Whether an approval event adds or settles an Inbox card. A resolution does not say
 * whether a card backed it, so any resolution naming one counts.
 */
export function approvalAffectsInbox(event: CommsStreamEvent): boolean {
  switch (event.event_type) {
    case "approval_requested":
      return (
        (event.payload_json as { backed_by_inbox?: unknown } | null)
          ?.backed_by_inbox === true
      );
    case "approval_resolved":
      return approvalHasDecisionCard(event);
    default:
      return false;
  }
}

/** Whether a posted message queued turns: one per mentioned agent, with no event of its own. */
export function messageQueuesTurns(event: CommsStreamEvent): boolean {
  if (event.event_type !== "message_posted") return false;
  const mentions = (event.payload_json as {
    message?: { mentioned_agent_ids?: unknown } | null;
  } | null)?.message?.mentioned_agent_ids;
  return Array.isArray(mentions) && mentions.length > 0;
}

export interface CommsStreamHub {
  getState: () => ChatStreamState;
  hasListeners: () => boolean;
  /** Starts over for a new connection, keeping the listeners. */
  reset: () => void;
  publishState: (state: ChatStreamState) => void;
  /** Returns whether the event is a lag-recovery snapshot. */
  publishEvent: (event: CommsStreamEvent) => boolean;
  subscribe: (listener: CommsStreamListener) => () => void;
}

/** Fans one comms event stream out to listeners that come and go. */
export function createCommsStreamHub(): CommsStreamHub {
  const listeners = new Set<CommsStreamListener>();
  const snapshots = new Map<string, CommsStreamEvent>();
  let state: ChatStreamState = "connecting";
  const greeting = createStreamGreeting();

  const startOver = () => {
    snapshots.clear();
    greeting.reset();
  };

  return {
    getState: () => state,
    hasListeners: () => listeners.size > 0,
    reset() {
      state = "connecting";
      startOver();
    },
    publishState(next) {
      state = next;
      if (next === "reconnecting" || next === "error") {
        // Rooms may change unseen while disconnected.
        startOver();
      }
      for (const listener of [...listeners]) {
        listener.onStateChange?.(next);
      }
    },
    publishEvent(event) {
      const room = snapshotRoom(event);
      const isLagRecovery = greeting.observe(
        event.event_type === "room_snapshot" ? event.room_id : null,
      );
      if (room) {
        snapshots.set(room.id, event);
      } else {
        // Any later event may outdate the snapshot, so it is no longer replayed.
        snapshots.delete(event.room_id);
      }
      for (const listener of [...listeners]) {
        listener.onEvent?.(event, isLagRecovery);
      }
      return isLagRecovery;
    },
    subscribe(listener) {
      listeners.add(listener);
      listener.onStateChange?.(state);
      for (const event of [...snapshots.values()]) {
        listener.onEvent?.(event);
      }
      return () => {
        listeners.delete(listener);
      };
    },
  };
}
