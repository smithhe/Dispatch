import type { ReactNode } from "react";
import type { UseQueryResult } from "@tanstack/react-query";
import { ApiError } from "../../../api/client";
import { StaleDataBanner } from "../../../components/ErrorBanner";
import type { ChatHubBucket } from "../../../lib/chatRuntime";
import type {
  AgentChatSessionSummary,
  ChatSessionListResponse,
} from "../../../types";
import { resolveBucketSectionLabel } from "./chatHubModel";

export interface ChatHubThreadListProps {
  sessionsQuery: UseQueryResult<ChatSessionListResponse, Error>;
  bucket: ChatHubBucket;
  visibleSessions: readonly AgentChatSessionSummary[];
  mainAllSessions: readonly AgentChatSessionSummary[];
  pinnedMainSessions: readonly AgentChatSessionSummary[];
  activeMainSessions: readonly AgentChatSessionSummary[];
  snoozedSessionsCount: number;
  archivedSessionsCount: number;
  onBucketChange: (nextBucket: ChatHubBucket) => void;
  renderSessionRow: (session: AgentChatSessionSummary) => ReactNode;
}

export function ChatHubThreadList({
  sessionsQuery,
  bucket,
  visibleSessions,
  mainAllSessions,
  pinnedMainSessions,
  activeMainSessions,
  snoozedSessionsCount,
  archivedSessionsCount,
  onBucketChange,
  renderSessionRow,
}: ChatHubThreadListProps) {
  const bucketSectionLabel = resolveBucketSectionLabel(bucket);

  return (
    <div className="chat-hub-list" aria-label="Filtered chat threads">
      <StaleDataBanner
        query={sessionsQuery}
        message="Unable to refresh threads"
      />
      {sessionsQuery.isLoading ? (
        <div className="agent-chat-rail-empty">Loading threads...</div>
      ) : sessionsQuery.isError && !sessionsQuery.data ? (
        <div className="agent-chat-rail-empty" role="alert">
          {sessionsQuery.error instanceof ApiError
            ? sessionsQuery.error.message
            : "Unable to load chat threads."}
        </div>
      ) : visibleSessions.length === 0 ? (
        bucket !== "all" ? (
          <section className="chat-hub-group" aria-label={bucketSectionLabel}>
            <div className="chat-hub-group-head is-focused">
              <h2 className="chat-hub-group-label">
                <span>{bucketSectionLabel}</span>
                <span className="chat-hub-group-count">0</span>
              </h2>
              <button
                type="button"
                className="chat-hub-focus-btn is-active"
                aria-label="Show all threads"
                onClick={() => onBucketChange("all")}
              >
                Show all
              </button>
            </div>
            <div className="agent-chat-rail-empty">
              No threads match this filter.
            </div>
          </section>
        ) : (
          <div className="agent-chat-rail-empty">
            {archivedSessionsCount > 0
              ? "No active threads. Expand Archived below to view archived chats."
              : "No threads match this filter."}
          </div>
        )
      ) : bucket === "all" ? (
        mainAllSessions.length === 0 ? (
          <div className="agent-chat-rail-empty">
            {snoozedSessionsCount > 0
              ? "All matching threads are snoozed."
              : "No threads match this filter."}
          </div>
        ) : (
          <>
            {pinnedMainSessions.length > 0 ? (
              <section className="chat-hub-group" aria-label="Pinned">
                <div className="chat-hub-group-head">
                  <h2 className="chat-hub-group-label">
                    <span>Pinned</span>
                    <span className="chat-hub-group-count">
                      {pinnedMainSessions.length}
                    </span>
                  </h2>
                  <button
                    type="button"
                    className="chat-hub-focus-btn"
                    aria-label="Focus Pinned threads"
                    onClick={() => onBucketChange("pinned")}
                  >
                    Focus
                  </button>
                </div>
                {pinnedMainSessions.map(renderSessionRow)}
              </section>
            ) : null}
            {activeMainSessions.length > 0 ? (
              <section className="chat-hub-group" aria-label="Active">
                <div className="chat-hub-group-head">
                  <h2 className="chat-hub-group-label">
                    <span>Active</span>
                    <span className="chat-hub-group-count">
                      {activeMainSessions.length}
                    </span>
                  </h2>
                  <button
                    type="button"
                    className="chat-hub-focus-btn"
                    aria-label="Focus Active threads"
                    onClick={() => onBucketChange("active")}
                  >
                    Focus
                  </button>
                </div>
                {activeMainSessions.map(renderSessionRow)}
              </section>
            ) : null}
          </>
        )
      ) : (
        <section className="chat-hub-group" aria-label={bucketSectionLabel}>
          <div className="chat-hub-group-head is-focused">
            <h2 className="chat-hub-group-label">
              <span>{bucketSectionLabel}</span>
              <span className="chat-hub-group-count">
                {visibleSessions.length}
              </span>
            </h2>
            <button
              type="button"
              className="chat-hub-focus-btn is-active"
              aria-label="Show all threads"
              onClick={() => onBucketChange("all")}
            >
              Show all
            </button>
          </div>
          {visibleSessions.map(renderSessionRow)}
        </section>
      )}
    </div>
  );
}
