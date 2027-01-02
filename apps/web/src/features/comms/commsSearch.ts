export type CommsRoomBucket = "all" | "needs_input" | "active" | "closed";

export interface AgentCommsSearchParams {
  room?: string;
  status?: CommsRoomBucket;
  /** Inline question to scroll to in the open room. */
  question?: string;
}
