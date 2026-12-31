export interface StreamGreeting {
  /** Starts over for a new connection. */
  reset: () => void;
  /**
   * Takes every event in order: the snapshot's subject, or `null` for a live event.
   * Returns whether it is a snapshot sent because the server dropped events.
   */
  observe: (snapshotId: string | null) => boolean;
}

/**
 * A connection greets with one snapshot per subject before any live event, so a snapshot
 * after either a live event or a repeated subject belongs to a recovery from lag.
 */
export function createStreamGreeting(): StreamGreeting {
  const greetedIds = new Set<string>();
  let done = false;

  return {
    reset() {
      greetedIds.clear();
      done = false;
    },
    observe(snapshotId) {
      if (snapshotId === null) {
        done = true;
        return false;
      }
      if (greetedIds.has(snapshotId)) done = true;
      greetedIds.add(snapshotId);
      return done;
    },
  };
}
