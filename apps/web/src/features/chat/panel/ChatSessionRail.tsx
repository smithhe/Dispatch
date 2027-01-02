import type { UseQueryResult } from "@tanstack/react-query";
import { ApiError } from "../../../api/client";
import { StaleDataBanner } from "../../../components/ErrorBanner";
import { getSessionUnreadCount } from "../../../lib/chatRuntime";
import { formatRelativeTime, formatRuntimeLabel } from "../../../lib/format";
import type {
  AgentChatSessionSummary,
  ChatSessionListResponse,
} from "../../../types";

export interface ChatSessionRailProps {
  sessionsQuery: UseQueryResult<ChatSessionListResponse>;
  sessions: AgentChatSessionSummary[];
  activeSessionId: string | null;
  creatingNew: boolean;
  includeArchived: boolean;
  isScopeArchived: boolean;
  hasSelectableAgents: boolean;
  onIncludeArchivedChange: (checked: boolean) => void;
  onOpenNewChat: () => void;
  onSelectSession: (sessionId: string) => void;
}

export function ChatSessionRail({
  sessionsQuery,
  sessions,
  activeSessionId,
  creatingNew,
  includeArchived,
  isScopeArchived,
  hasSelectableAgents,
  onIncludeArchivedChange,
  onOpenNewChat,
  onSelectSession,
}: ChatSessionRailProps) {
  return (
    <aside className="agent-chat-rail" aria-label="Agent chat sessions list">
      <div className="agent-chat-rail-head">
        <button
          type="button"
          className="header-action is-primary"
          disabled={isScopeArchived || !hasSelectableAgents}
          onClick={onOpenNewChat}
        >
          + New Chat
        </button>
        <label className="agent-chat-archived-toggle">
          <input
            type="checkbox"
            checked={includeArchived}
            onChange={(e) => onIncludeArchivedChange(e.target.checked)}
          />
          <span>Archived</span>
        </label>
      </div>

      <div className="agent-chat-session-list">
        <StaleDataBanner
          query={sessionsQuery}
          message="Unable to refresh chats"
        />
        {sessionsQuery.isLoading ? (
          <div className="agent-chat-rail-empty">Loading chats...</div>
        ) : sessionsQuery.isError && !sessionsQuery.data ? (
          <div className="agent-chat-rail-empty" role="alert">
            {sessionsQuery.error instanceof ApiError
              ? sessionsQuery.error.message
              : "Unable to load chat sessions."}
          </div>
        ) : sessions.length === 0 ? (
          <div className="agent-chat-rail-empty">
            No {includeArchived ? "" : "active "}chats yet.
            {!isScopeArchived && hasSelectableAgents
              ? " Start a new chat with an agent."
              : ""}
          </div>
        ) : (
          sessions.map((session) => {
            const isSelected = !creatingNew && activeSessionId === session.id;
            const unreadCount = getSessionUnreadCount(session);
            return (
              <button
                key={session.id}
                type="button"
                className={`agent-chat-session-item${isSelected ? " is-active" : ""}${session.status === "archived" ? " is-archived" : ""}`}
                aria-current={isSelected ? "true" : undefined}
                onClick={() => onSelectSession(session.id)}
              >
                <div className="agent-chat-session-top">
                  <span className="agent-chat-session-title">
                    {session.title}
                  </span>
                  <span className="agent-chat-session-badges">
                    {unreadCount > 0 ? (
                      <span className="nav-badge">{unreadCount}</span>
                    ) : null}
                    {session.pinned ? (
                      <span className="agent-chat-pin-badge">Pinned</span>
                    ) : null}
                    {session.status === "archived" ? (
                      <span className="pill">Archived</span>
                    ) : null}
                  </span>
                </div>
                <div className="agent-chat-session-meta">
                  <span>{session.agent_name}</span>
                  <span>·</span>
                  <span>{formatRuntimeLabel(session.agent_runtime_kind)}</span>
                  <span>·</span>
                  <span>
                    {session.message_count}{" "}
                    {session.message_count === 1 ? "msg" : "msgs"}
                  </span>
                </div>
                {session.last_message_preview ? (
                  <p className="agent-chat-session-preview">
                    {session.last_message_preview}
                  </p>
                ) : null}
                <span className="agent-chat-session-time">
                  {formatRelativeTime(session.last_message_at)}
                </span>
              </button>
            );
          })
        )}
      </div>
    </aside>
  );
}
