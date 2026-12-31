import { createContext, useContext } from "react";
import type { ChatStreamState } from "../api/client";
import type { CommsRoomSummary, CommsStreamEvent } from "../types";

export interface CommsStreamListener {
  onEvent?: (event: CommsStreamEvent) => void;
  onStateChange?: (state: ChatStreamState) => void;
}

export interface GlobalCommsStreamContextValue {
  streamState: ChatStreamState;
  /**
   * Replays the current connection state and the latest snapshot of each room, then
   * delivers live events. Returns the unsubscribe function.
   */
  subscribe: (listener: CommsStreamListener) => () => void;
  /** Coalesces refetches of every `["comms-rooms"]` query. */
  scheduleRoomsRefresh: () => void;
}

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

export interface CommsStreamHub {
  getState: () => ChatStreamState;
  hasListeners: () => boolean;
  /** Starts over for a new connection, keeping the listeners. */
  reset: () => void;
  publishState: (state: ChatStreamState) => void;
  publishEvent: (event: CommsStreamEvent) => void;
  subscribe: (listener: CommsStreamListener) => () => void;
}

/** Fans one comms event stream out to listeners that come and go. */
export function createCommsStreamHub(): CommsStreamHub {
  const listeners = new Set<CommsStreamListener>();
  const snapshots = new Map<string, CommsStreamEvent>();
  let state: ChatStreamState = "connecting";

  return {
    getState: () => state,
    hasListeners: () => listeners.size > 0,
    reset() {
      state = "connecting";
      snapshots.clear();
    },
    publishState(next) {
      state = next;
      if (next === "reconnecting" || next === "error") {
        // Rooms may change unseen while disconnected.
        snapshots.clear();
      }
      for (const listener of [...listeners]) {
        listener.onStateChange?.(next);
      }
    },
    publishEvent(event) {
      const room = snapshotRoom(event);
      if (room) {
        snapshots.set(room.id, event);
      } else {
        // Any later event may outdate the snapshot, so it is no longer replayed.
        snapshots.delete(event.room_id);
      }
      for (const listener of [...listeners]) {
        listener.onEvent?.(event);
      }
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
