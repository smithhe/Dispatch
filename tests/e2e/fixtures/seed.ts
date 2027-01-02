/** Names and ids of the workspace every reset restores (`crates/dispatch-e2e-server/src/seed.rs`). */

export const TICKETS = {
  ready: { id: "tkt_ready_1", title: "Implement streaming retry indicator" },
  inProgress: { id: "tkt_progress_1", title: "Audit comms approval badges" },
  /** The only non-code ticket, so the only one that can be completed without a merged PR. */
  inReview: { id: "tkt_review_1", title: "Document runtime capability flags" },
} as const;

/** The pending question on `TICKETS.inProgress`, which is also the only inbox card. */
export const SEED_CARD = {
  id: "card_seed_1",
  title: "Confirm retry backoff ceiling",
  question: "Should SSE reconnect backoff cap at 15 seconds?",
  options: ["Cap at 15s", "Cap at 30s"],
} as const;
