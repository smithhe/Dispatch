import type { ReactNode } from "react";
import type { AgentChatSessionSummary } from "../../../types";

export interface ChatHubCollapsibleFooterProps {
  variant: "snoozed" | "archived";
  listId: string;
  label: string;
  ariaLabel: string;
  focusAriaLabel: string;
  isOpen: boolean;
  isSearchActive?: boolean;
  sessions: readonly AgentChatSessionSummary[];
  onToggle: () => void;
  onFocus: () => void;
  renderSessionRow: (session: AgentChatSessionSummary) => ReactNode;
}

export function ChatHubCollapsibleFooter({
  variant,
  listId,
  label,
  ariaLabel,
  focusAriaLabel,
  isOpen,
  isSearchActive = false,
  sessions,
  onToggle,
  onFocus,
  renderSessionRow,
}: ChatHubCollapsibleFooterProps) {
  const rootClassName = [
    "chat-hub-snoozed-footer",
    variant === "archived" ? "chat-hub-archived-footer" : "",
    isOpen ? "is-open" : "",
    isSearchActive ? "is-search-active" : "",
  ]
    .filter(Boolean)
    .join(" ");

  return (
    <div className={rootClassName} aria-label={ariaLabel}>
      <div className="chat-hub-snoozed-head">
        <button
          type="button"
          className="chat-hub-snoozed-toggle"
          aria-expanded={isOpen}
          aria-controls={listId}
          onClick={onToggle}
        >
          <span className="chat-hub-snoozed-toggle-left">
            <svg
              className={`chat-hub-snoozed-chevron${isOpen ? " is-open" : ""}`}
              width="12"
              height="12"
              viewBox="0 0 16 16"
              fill="none"
              aria-hidden="true"
            >
              <path
                d="M6 4.25 10.25 8 6 11.75"
                stroke="currentColor"
                strokeWidth="1.5"
                strokeLinecap="round"
                strokeLinejoin="round"
              />
            </svg>
            <span>{label}</span>
            <span className="chat-hub-snoozed-count">{sessions.length}</span>
          </span>
        </button>
        <button
          type="button"
          className="chat-hub-focus-btn"
          aria-label={focusAriaLabel}
          onClick={onFocus}
        >
          Focus
        </button>
      </div>
      {isOpen ? (
        <div id={listId} className="chat-hub-snoozed-list">
          {sessions.map(renderSessionRow)}
        </div>
      ) : null}
    </div>
  );
}
