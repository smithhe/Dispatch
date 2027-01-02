import type { UseQueryResult } from "@tanstack/react-query";
import { ApiError } from "../../../api/client";
import type {
  AgentChatSessionDetailResponse,
  ChatScopeKind,
} from "../../../types";
import { formatScopeLabel } from "./chatPanelModel";

export function ChatPanelHeader({
  headingId,
  scopeKind,
  productName,
  productId,
  isScopeArchived,
  resolvedHeading,
  resolvedSubheading,
  onClose,
}: {
  headingId: string;
  scopeKind?: ChatScopeKind;
  productName?: string;
  productId?: string;
  isScopeArchived: boolean;
  resolvedHeading: string;
  resolvedSubheading: string;
  onClose?: () => void;
}) {
  return (
    <header className="agent-chat-head">
      <div className="agent-chat-head-copy">
        <div className="agent-chat-head-eyebrow-row">
          <span className="dash-eyebrow">Interactive Agent Chat</span>
          {scopeKind ? (
            <span className="pill">
              {formatScopeLabel(scopeKind, productName, productId)}
            </span>
          ) : null}
          {isScopeArchived ? (
            <span className="pill pill-stopped">Archived Product</span>
          ) : null}
        </div>
        <h2 id={headingId} className="agent-chat-title">
          {resolvedHeading}
        </h2>
        <p className="agent-chat-sub">{resolvedSubheading}</p>
      </div>
      {onClose ? (
        <button type="button" className="btn btn-sm btn-ghost" onClick={onClose}>
          Close
        </button>
      ) : null}
    </header>
  );
}

export function ChatEmptyState({
  activeSessionId,
  detailQuery,
  isScopeArchived,
  hasSelectableAgents,
  onOpenNewChat,
}: {
  activeSessionId: string | null;
  detailQuery: UseQueryResult<AgentChatSessionDetailResponse>;
  isScopeArchived: boolean;
  hasSelectableAgents: boolean;
  onOpenNewChat: () => void;
}) {
  if (activeSessionId && detailQuery.isLoading) {
    return (
      <div className="agent-chat-empty-state" role="status">
        <p className="agent-chat-empty-sub">Loading chat session...</p>
      </div>
    );
  }
  if (activeSessionId && detailQuery.isError) {
    return (
      <div className="agent-chat-empty-state">
        <h3 className="agent-chat-empty-title">Unable to load chat session</h3>
        <div className="form-error" role="alert">
          {detailQuery.error instanceof ApiError
            ? detailQuery.error.message
            : "Failed to load selected chat thread."}
        </div>
        <button
          type="button"
          className="inbox-btn roster-btn-sm"
          onClick={() => void detailQuery.refetch()}
        >
          Retry
        </button>
      </div>
    );
  }
  return (
    <div className="agent-chat-empty-state">
      <h3 className="agent-chat-empty-title">No chat session selected</h3>
      <p className="agent-chat-empty-sub">
        {isScopeArchived
          ? "This product is archived and has no active chat sessions."
          : !hasSelectableAgents
            ? "No active attached agent is available to start a new chat."
            : "Start a persistent conversation with any attached roster agent."}
      </p>
      {!isScopeArchived && hasSelectableAgents ? (
        <button
          type="button"
          className="header-action is-primary"
          onClick={onOpenNewChat}
        >
          + New Chat
        </button>
      ) : null}
    </div>
  );
}
