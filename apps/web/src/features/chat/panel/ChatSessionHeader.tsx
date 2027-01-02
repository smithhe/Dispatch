import type { FormEvent, RefObject } from "react";
import type { UseQueryResult } from "@tanstack/react-query";
import type { ChatStreamState } from "../../../api/client";
import { ErrorBanner, StaleDataBanner } from "../../../components/ErrorBanner";
import { formatAgentInitials, formatRuntimeLabel } from "../../../lib/format";
import type {
  AgentChatSessionDetailResponse,
  AgentChatSessionSummary,
  ChatTurnListResponse,
  OwnerAgentDetail,
} from "../../../types";
import {
  ACTION_ERROR_TITLES,
  STREAM_ERROR_MESSAGE,
  type ChatActionError,
  type FailedSendState,
} from "./chatPanelModel";

export interface ChatSessionHeaderProps {
  activeSession: AgentChatSessionSummary;
  sessionMeta: string;
  isSnoozed: boolean;
  isScopeArchived: boolean;
  renaming: boolean;
  renameDraft: string;
  renameInputRef: RefObject<HTMLInputElement | null>;
  isUpdatePendingForActive: boolean;
  onRenameDraftChange: (value: string) => void;
  onRenameSubmit: (event: FormEvent) => void;
  onCancelRename: () => void;
  streamState: ChatStreamState;
  streamErrorAt: string | null;
  onManualReconnect: () => void;
  onDismissStreamError: () => void;
  activeSessionAgent: OwnerAgentDetail | undefined;
  activeAgentAuthStatus: OwnerAgentDetail["harness_auth_status"];
  isActiveHostOffline: boolean;
  isProviderDisconnected: boolean;
  disconnectedProviderStatusText: string;
  onNavigateHosts?: () => void;
  onNavigateAgentSettings?: (agentId: string) => void;
  onNavigateProviders?: () => void;
  rollbackNotice: string | null;
  onDismissRollbackNotice: () => void;
  compactNotice: string | null;
  onDismissCompactNotice: () => void;
  failedSend: FailedSendState | null;
  detailQuery: UseQueryResult<AgentChatSessionDetailResponse>;
  turnsQuery: UseQueryResult<ChatTurnListResponse>;
  actionError: ChatActionError | null;
  onDismissActionError: () => void;
}

export function ChatSessionHeader({
  activeSession,
  sessionMeta,
  isSnoozed,
  isScopeArchived,
  renaming,
  renameDraft,
  renameInputRef,
  isUpdatePendingForActive,
  onRenameDraftChange,
  onRenameSubmit,
  onCancelRename,
  streamState,
  streamErrorAt,
  onManualReconnect,
  onDismissStreamError,
  activeSessionAgent,
  activeAgentAuthStatus,
  isActiveHostOffline,
  isProviderDisconnected,
  disconnectedProviderStatusText,
  onNavigateHosts,
  onNavigateAgentSettings,
  onNavigateProviders,
  rollbackNotice,
  onDismissRollbackNotice,
  compactNotice,
  onDismissCompactNotice,
  failedSend,
  detailQuery,
  turnsQuery,
  actionError,
  onDismissActionError,
}: ChatSessionHeaderProps) {
  return (
    <>
      {/* Active session toolbar */}
      <div className="agent-chat-session-bar">
        <span className="agent-chat-avatar" aria-hidden="true">
          {formatAgentInitials(activeSession.agent_name)}
        </span>
        {renaming ? (
          <form className="agent-chat-rename-form" onSubmit={onRenameSubmit}>
            <input
              ref={renameInputRef}
              aria-label="Rename chat session"
              className="field-input inbox-field-control agent-chat-rename-input"
              value={renameDraft}
              maxLength={160}
              disabled={isScopeArchived || isUpdatePendingForActive}
              autoFocus
              onChange={(e) => onRenameDraftChange(e.target.value)}
            />
            <button
              type="submit"
              className="header-action is-primary"
              disabled={isScopeArchived || isUpdatePendingForActive}
            >
              Save
            </button>
            <button
              type="button"
              className="header-action"
              onClick={onCancelRename}
            >
              Cancel
            </button>
          </form>
        ) : (
          <h3
            className="agent-chat-session-bar-title"
            title={activeSession.title}
          >
            {activeSession.title}
          </h3>
        )}
        <p className="agent-chat-session-bar-meta" title={sessionMeta}>
          {sessionMeta}
        </p>
        <div className="agent-chat-session-bar-status">
          {activeSession.pinned ? (
            <span className="agent-chat-pin-badge">Pinned</span>
          ) : null}
          {isSnoozed ? <span className="pill pill-blocked">Snoozed</span> : null}
          {activeSession.status === "archived" ? (
            <span className="pill">Archived</span>
          ) : null}
          {streamState === "open" ? (
            <span
              className="chat-stream-pill is-live"
              title="Live SSE stream connected"
            >
              Live
            </span>
          ) : streamState === "reconnecting" ? (
            <span className="chat-stream-pill is-reconnecting">
              Reconnecting
            </span>
          ) : streamState === "error" ? (
            <span className="chat-stream-error-group">
              <span
                className="pill pill-stopped"
                role="status"
                title="Live SSE stream disconnected"
              >
                Disconnected
              </span>
              {streamErrorAt ? null : (
                <button
                  type="button"
                  className="roster-inline-link"
                  onClick={onManualReconnect}
                >
                  Reconnect
                </button>
              )}
            </span>
          ) : null}
        </div>
      </div>

      {isActiveHostOffline ? (
        <div
          className="provider-readiness-callout agent-chat-provider-callout"
          role="status"
        >
          <span>
            Host{" "}
            <strong>
              {activeSessionAgent?.host_name ??
                activeSessionAgent?.host_id ??
                "Assigned host"}
            </strong>{" "}
            is currently offline. Reconnect <code>dispatch-host</code> to run
            live chat turns with <strong>{activeSession.agent_name}</strong>.
          </span>
          {onNavigateHosts ? (
            <button
              type="button"
              className="roster-inline-link"
              onClick={onNavigateHosts}
            >
              Open Settings → Hosts
            </button>
          ) : (
            <a href="/settings?tab=hosts" className="roster-inline-link">
              Open Settings → Hosts
            </a>
          )}
        </div>
      ) : isProviderDisconnected ? (
        <div
          className="provider-readiness-callout agent-chat-provider-callout"
          role="status"
        >
          <span>
            <strong>{activeSession.agent_name}</strong> ·{" "}
            {formatRuntimeLabel(activeSession.agent_runtime_kind)} on{" "}
            {activeSessionAgent?.host_name ??
              activeSessionAgent?.host_id ??
              "Local Host"}
            .{" "}
            {activeAgentAuthStatus === "binary_missing"
              ? "Harness CLI not found. Install it on this host or change the assigned host."
              : activeAgentAuthStatus === "auth_required"
                ? "Sign in to this harness to run live chat turns."
                : `Harness status: ${disconnectedProviderStatusText}. Check Agent Settings to run live chat turns.`}
          </span>
          {onNavigateAgentSettings ? (
            <button
              type="button"
              className="roster-inline-link"
              onClick={() => onNavigateAgentSettings(activeSession.agent_id)}
            >
              Open Agent Settings
            </button>
          ) : onNavigateProviders ? (
            <button
              type="button"
              className="roster-inline-link"
              onClick={onNavigateProviders}
            >
              Open Agent Settings
            </button>
          ) : (
            <a
              href={`/agents?configure=${encodeURIComponent(activeSession.agent_id)}`}
              className="roster-inline-link"
            >
              Open Agent Settings
            </a>
          )}
        </div>
      ) : null}

      {rollbackNotice ? (
        <div className="success-banner agent-chat-inline-alert" role="status">
          <span>{rollbackNotice}</span>
          <button
            type="button"
            className="btn btn-sm btn-ghost"
            onClick={onDismissRollbackNotice}
          >
            Dismiss
          </button>
        </div>
      ) : null}

      {compactNotice ? (
        <div className="success-banner agent-chat-inline-alert" role="status">
          <span>{compactNotice}</span>
          <button
            type="button"
            className="btn btn-sm btn-ghost"
            onClick={onDismissCompactNotice}
          >
            Dismiss
          </button>
        </div>
      ) : null}

      {/* A failed send already says what is wrong, and its Retry refreshes the chat too. */}
      {failedSend ? null : (
        <StaleDataBanner
          query={detailQuery.isError ? detailQuery : turnsQuery}
          // The transcript shows without its turns, but not the other way round: a chat
          // that never loaded has its error in the transcript's place.
          hasData={
            detailQuery.data !== undefined ||
            (!detailQuery.isError && turnsQuery.data !== undefined)
          }
          message={
            !detailQuery.isError && turnsQuery.data === undefined
              ? "Unable to load chat turns"
              : "Unable to refresh this chat"
          }
          className="agent-chat-inline-alert"
          sessionId={activeSession.id}
          onRetry={() => {
            void detailQuery.refetch();
            void turnsQuery.refetch();
          }}
        />
      )}

      {streamState === "error" && streamErrorAt ? (
        <ErrorBanner
          className="agent-chat-inline-alert"
          details={{
            title: "Live stream failed",
            message: STREAM_ERROR_MESSAGE,
            sessionId: activeSession.id,
            timestamp: streamErrorAt,
          }}
          retryLabel="Reconnect"
          onRetry={onManualReconnect}
          onDismiss={onDismissStreamError}
        />
      ) : null}

      {actionError ? (
        <ErrorBanner
          className="agent-chat-inline-alert"
          details={{
            title: ACTION_ERROR_TITLES[actionError.kind],
            message: actionError.message,
            sessionId: activeSession.id,
            turnId: actionError.turnId,
            timestamp: actionError.at,
          }}
          onRetry={actionError.retry}
          onDismiss={onDismissActionError}
        />
      ) : null}
    </>
  );
}
