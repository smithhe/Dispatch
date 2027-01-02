import type { FormEvent } from "react";
import {
  formatCompactElapsed,
  getSessionUnreadCount,
  isSessionAttentionOrUnread,
  isSessionSnoozed,
} from "../../../lib/chatRuntime";
import type { AgentChatSessionSummary, OrgChatStreamEvent } from "../../../types";
import { getRowStatusIndicator } from "./chatHubModel";

function renderHighlightedText(text: string, query: string) {
  const trimmed = query.trim();
  if (!trimmed) return text;
  const escaped = trimmed.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const regex = new RegExp(`(${escaped})`, "ig");
  const parts = text.split(regex);
  if (parts.length <= 1) return text;
  const lower = trimmed.toLowerCase();
  return parts.map((part, idx) =>
    part.toLowerCase() === lower ? (
      <mark key={idx} className="chat-hub-search-mark">
        {part}
      </mark>
    ) : (
      part
    ),
  );
}

export interface ChatHubThreadRowProps {
  session: AgentChatSessionSummary;
  isSelected: boolean;
  isRunning: boolean;
  nowMs: number;
  liveEvent?: OrgChatStreamEvent;
  searchQuery: string;
  menuOpen: boolean;
  isRenaming: boolean;
  renameDraft: string;
  isUpdating: boolean;
  onSelect: (sessionId: string) => void;
  onToggleMenu: (sessionId: string, trigger: HTMLButtonElement) => void;
  onRenameDraftChange: (value: string) => void;
  onRenameSubmit: (event: FormEvent, sessionId: string) => void;
  onRenameCancel: () => void;
}

export function ChatHubThreadRow({
  session,
  isSelected,
  isRunning,
  nowMs,
  liveEvent,
  searchQuery,
  menuOpen,
  isRenaming,
  renameDraft,
  isUpdating,
  onSelect,
  onToggleMenu,
  onRenameDraftChange,
  onRenameSubmit,
  onRenameCancel,
}: ChatHubThreadRowProps) {
  const unreadCount = getSessionUnreadCount(session);
  const snoozed = isSessionSnoozed(session, nowMs);
  const needsAttention = isSessionAttentionOrUnread(session, nowMs);
  const statusIndicator = getRowStatusIndicator(
    session,
    unreadCount,
    snoozed,
    nowMs,
    isRunning,
    liveEvent,
  );
  const elapsed = formatCompactElapsed(
    session.last_message_at || session.updated_at,
    nowMs,
  );

  const trimmedSearch = searchQuery.trim();
  const isSearchMatch = trimmedSearch.length > 0;

  return (
    <div
      className={`chat-hub-row${isSelected ? " is-active" : ""}${session.status === "archived" ? " is-archived" : ""}${needsAttention ? " is-attention" : ""}${isSearchMatch ? " is-search-match" : ""}`}
    >
      {isRenaming ? (
        <form
          className="chat-hub-inline-rename"
          onSubmit={(e) => onRenameSubmit(e, session.id)}
        >
          <input
            aria-label={`Rename thread ${session.title}`}
            className="field-input inbox-field-control"
            value={renameDraft}
            maxLength={160}
            autoFocus
            onChange={(e) => onRenameDraftChange(e.target.value)}
          />
          <button
            type="submit"
            className="inbox-btn inbox-btn-primary roster-btn-sm"
            disabled={isUpdating}
          >
            Save
          </button>
          <button
            type="button"
            className="btn btn-sm btn-ghost"
            onClick={onRenameCancel}
          >
            Cancel
          </button>
        </form>
      ) : (
        <div className="chat-hub-row-main">
          <button
            type="button"
            className="chat-hub-row-select"
            aria-current={isSelected ? "true" : undefined}
            onClick={() => onSelect(session.id)}
          >
            <div className="chat-hub-row-line1">
              {session.pinned ? (
                <span
                  className="chat-hub-row-pin"
                  title="Pinned"
                  aria-label="Pinned"
                >
                  <svg
                    width="11"
                    height="11"
                    viewBox="0 0 16 16"
                    fill="none"
                    aria-hidden="true"
                  >
                    <path
                      d="M9.8 2.2 13.8 6.2 12.4 7.6 11.4 7.1 8.8 9.7 9.4 12.1 8.2 13.3 5.5 10.6 2.5 13.6 2.4 13.5 5.4 10.5 2.7 7.8 3.9 6.6 6.3 7.2 8.9 4.6 8.4 3.6 9.8 2.2Z"
                      fill="currentColor"
                    />
                  </svg>
                </span>
              ) : null}
              <span className="chat-hub-row-title" title={session.title}>
                {renderHighlightedText(session.title, trimmedSearch)}
              </span>
              {isRunning ? (
                <span
                  className="chat-hub-row-spinner"
                  role="status"
                  aria-label="In progress"
                  title="In progress"
                >
                  <svg
                    width="14"
                    height="14"
                    viewBox="0 0 16 16"
                    fill="none"
                    aria-hidden="true"
                  >
                    <circle
                      cx="8"
                      cy="8"
                      r="6"
                      stroke="currentColor"
                      strokeOpacity="0.24"
                      strokeWidth="2"
                    />
                    <path
                      d="M14 8a6 6 0 0 0-6-6"
                      stroke="currentColor"
                      strokeWidth="2"
                      strokeLinecap="round"
                    />
                  </svg>
                </span>
              ) : elapsed ? (
                <span className="chat-hub-row-time">{elapsed}</span>
              ) : null}
            </div>
            <div className="chat-hub-row-line2">
              <span className="chat-hub-row-agent" title={session.agent_name}>
                {renderHighlightedText(session.agent_name, trimmedSearch)}
              </span>
              {statusIndicator ? (
                <span
                  className={`chat-hub-row-status is-${statusIndicator.tone}`}
                >
                  <span
                    className="chat-hub-row-status-dot"
                    aria-hidden="true"
                  />
                  <span>{statusIndicator.label}</span>
                </span>
              ) : null}
            </div>
          </button>

          <div className="chat-hub-row-menu-wrap">
            <button
              type="button"
              className="btn btn-sm btn-ghost chat-hub-row-menu-btn"
              aria-label={`Thread actions for ${session.title}`}
              aria-haspopup="menu"
              aria-expanded={menuOpen}
              onClick={(e) => onToggleMenu(session.id, e.currentTarget)}
            >
              ···
            </button>
          </div>
        </div>
      )}
    </div>
  );
}
