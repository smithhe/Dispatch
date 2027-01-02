import type {
  FormEvent,
  KeyboardEvent as ReactKeyboardEvent,
  RefObject,
} from "react";
import { ApiError } from "../../../api/client";
import {
  ChatComposer,
  type SlashPaletteEntry,
} from "../../../components/ChatComposer";
import { ErrorBanner } from "../../../components/ErrorBanner";
import {
  formatCompactTokens,
  type DerivedChatRuntimeState,
} from "../../../lib/chatRuntime";
import { formatRelativeTime } from "../../../lib/format";
import type {
  AgentChatSessionSummary,
  ChatContextUsage,
} from "../../../types";
import {
  formatTurnStatusLabel,
  turnStatusPillClass,
  type FailedSendState,
} from "./chatPanelModel";
import { ChatDockActions, type ChatDockActionsProps } from "./ChatDockActions";

function ChatContextMeter({ usage }: { usage: ChatContextUsage | null }) {
  const pct =
    usage?.percent_used !== undefined && usage?.percent_used !== null
      ? Math.max(0, Math.min(100, usage.percent_used))
      : null;
  const tone =
    pct === null
      ? "is-unknown"
      : pct >= 90
        ? "is-danger"
        : pct >= 70
          ? "is-warn"
          : "is-ok";
  const radius = 6.5;
  const circumference = 2 * Math.PI * radius;
  const dashOffset =
    pct === null ? circumference : circumference * (1 - pct / 100);
  const tokenText =
    usage?.used_tokens !== undefined && usage?.max_tokens !== undefined
      ? `${formatCompactTokens(usage.used_tokens)} / ${formatCompactTokens(usage.max_tokens)}`
      : usage?.used_tokens !== undefined
        ? `${formatCompactTokens(usage.used_tokens)} tokens`
        : null;
  const meterLabel =
    pct !== null
      ? tokenText
        ? `${Math.round(pct)}% · ${tokenText}`
        : `${Math.round(pct)}%`
      : usage?.compacted_at
        ? "Context · Compacted"
        : "Context · Ready";
  const meterTitle =
    pct !== null
      ? `Context window: ${Math.round(pct)}% used${tokenText ? ` (${tokenText})` : ""}${usage?.compacted_at ? ` · Last compacted ${formatRelativeTime(usage.compacted_at)}` : ""}`
      : "Context window telemetry updates as provider token usage is reported.";

  return (
    <div
      className={`chat-context-meter ${tone}`}
      title={meterTitle}
      aria-label={`Context window ${meterLabel}`}
    >
      <svg
        className="chat-context-ring"
        width="16"
        height="16"
        viewBox="0 0 16 16"
        aria-hidden="true"
      >
        <circle
          className="chat-context-ring-track"
          cx="8"
          cy="8"
          r={radius}
          fill="none"
          strokeWidth="2"
        />
        <circle
          className="chat-context-ring-fill"
          cx="8"
          cy="8"
          r={radius}
          fill="none"
          strokeWidth="2"
          strokeDasharray={circumference}
          strokeDashoffset={dashOffset}
          strokeLinecap="round"
          transform="rotate(-90 8 8)"
        />
      </svg>
      <span className={`chat-context-label${pct === null ? " is-optional" : ""}`}>
        {pct !== null && tokenText ? (
          <>
            {Math.round(pct)}%<span className="is-optional"> · {tokenText}</span>
          </>
        ) : (
          meterLabel
        )}
      </span>
    </div>
  );
}

export interface ChatComposerDockProps {
  activeSession: AgentChatSessionSummary;
  composerWrapRef: RefObject<HTMLDivElement | null>;
  composerTextareaRef: RefObject<HTMLTextAreaElement | null>;
  messageDraft: string;
  draftBytes: number;
  hasDraft: boolean;
  isDraftTooLong: boolean;
  composerDisabled: boolean;
  isTranscriptReady: boolean;
  isScopeArchived: boolean;
  isSessionArchived: boolean;
  isAgentDisabled: boolean;
  hasActiveTurn: boolean;
  activeTurn: DerivedChatRuntimeState["activeTurn"];
  queuedTurnsCount: number;
  contextUsage: ChatContextUsage | null;
  canSteerNow: boolean;
  canCompactNow: boolean;
  isClientSendPending: boolean;
  isSteerPendingForActive: boolean;
  isInterruptPendingForActive: boolean;
  isCompactPendingForActive: boolean;
  slashPaletteOpen: boolean;
  slashQuery: string;
  filteredSlashEntries: readonly SlashPaletteEntry[];
  slashActiveIndex: number;
  onSlashActiveIndexChange: (index: number) => void;
  onSelectSlashEntry: (entry: SlashPaletteEntry) => void;
  onToggleSlashPalette: () => void;
  onDraftChange: (value: string) => void;
  onComposerKeyDown: (event: ReactKeyboardEvent<HTMLTextAreaElement>) => void;
  onSendSubmit: (event?: FormEvent) => void;
  onRetrySend: (content: string) => void;
  onSteerClick: () => void;
  onInterruptClick: () => void;
  onCompactClick: () => void;
  failedSend: FailedSendState | null;
  onDismissFailedSend: (mutationId: number) => void;
  dockActions: ChatDockActionsProps;
}

export function ChatComposerDock({
  activeSession,
  composerWrapRef,
  composerTextareaRef,
  messageDraft,
  draftBytes,
  hasDraft,
  isDraftTooLong,
  composerDisabled,
  isTranscriptReady,
  isScopeArchived,
  isSessionArchived,
  isAgentDisabled,
  hasActiveTurn,
  activeTurn,
  queuedTurnsCount,
  contextUsage,
  canSteerNow,
  canCompactNow,
  isClientSendPending,
  isSteerPendingForActive,
  isInterruptPendingForActive,
  isCompactPendingForActive,
  slashPaletteOpen,
  slashQuery,
  filteredSlashEntries,
  slashActiveIndex,
  onSlashActiveIndexChange,
  onSelectSlashEntry,
  onToggleSlashPalette,
  onDraftChange,
  onComposerKeyDown,
  onSendSubmit,
  onRetrySend,
  onSteerClick,
  onInterruptClick,
  onCompactClick,
  failedSend,
  onDismissFailedSend,
  dockActions,
}: ChatComposerDockProps) {
  return (
    <div className="agent-chat-dock">
      <ChatComposer
        wrapRef={composerWrapRef}
        textareaRef={composerTextareaRef}
        textareaLabel={`Message ${activeSession.agent_name}`}
        placeholder={
          isScopeArchived
            ? "Product is archived — messaging disabled"
            : isSessionArchived
              ? "Session is archived — restore to reply"
              : isAgentDisabled
                ? "Agent is disabled — messaging disabled"
                : hasActiveTurn
                  ? canSteerNow
                    ? `Queue a follow-up or Steer ${activeSession.agent_name} mid-turn...`
                    : `Queue a follow-up for ${activeSession.agent_name}...`
                  : `Message ${activeSession.agent_name}... (Type / for commands & skills, Shift+Enter for newline)`
        }
        value={messageDraft}
        valueBytes={draftBytes}
        disabled={composerDisabled}
        onValueChange={onDraftChange}
        onKeyDown={onComposerKeyDown}
        onSubmit={onSendSubmit}
        slash={{
          open: slashPaletteOpen,
          query: slashQuery,
          entries: filteredSlashEntries,
          activeIndex: slashActiveIndex,
          onActiveIndexChange: onSlashActiveIndexChange,
          onSelect: onSelectSlashEntry,
          onToggle: onToggleSlashPalette,
        }}
        sendLabel={
          isClientSendPending ? "Sending..." : hasActiveTurn ? "Queue" : "Send"
        }
        sendDisabled={composerDisabled || !hasDraft || isDraftTooLong}
        notices={
          <>
            {isSessionArchived && !isScopeArchived ? (
              <div className="agent-chat-notice" role="status">
                This chat session is archived. Restore it to send new messages.
              </div>
            ) : null}
            {isAgentDisabled ? (
              <div className="agent-chat-notice" role="status">
                {activeSession.agent_name} is disabled. Existing transcripts
                remain readable, but new messages are disabled.
              </div>
            ) : null}
            {failedSend ? (
              <ErrorBanner
                details={{
                  title: "Send message failed",
                  message:
                    failedSend.error instanceof ApiError
                      ? failedSend.error.message
                      : "Failed to send message to agent.",
                  sessionId: activeSession.id,
                  timestamp: new Date(failedSend.submittedAt).toISOString(),
                }}
                retryDisabled={
                  !isTranscriptReady ||
                  isDraftTooLong ||
                  isSteerPendingForActive ||
                  isScopeArchived ||
                  isSessionArchived ||
                  isAgentDisabled
                }
                onRetry={() =>
                  // The draft may be an edit of the failed message.
                  hasDraft ? onSendSubmit() : onRetrySend(failedSend.content)
                }
                onDismiss={() => onDismissFailedSend(failedSend.id)}
              />
            ) : null}
          </>
        }
        tools={
          <>
            <ChatContextMeter usage={contextUsage} />

            <button
              type="button"
              className="chat-composer-tool-btn"
              disabled={!canCompactNow}
              title="Compact conversation context (/compact)"
              onClick={onCompactClick}
            >
              {isCompactPendingForActive ? "Compacting..." : "Compact"}
            </button>

            {activeTurn ? (
              <span
                className={turnStatusPillClass(activeTurn.status)}
                role="status"
              >
                {formatTurnStatusLabel(activeTurn.status)}
              </span>
            ) : null}
            {queuedTurnsCount > 0 ? (
              <span className="chat-queued-count">
                {queuedTurnsCount} queued
              </span>
            ) : null}
          </>
        }
        // While a turn runs, Stop stands alone until there is something to send.
        showSend={!hasActiveTurn || hasDraft}
        secondaryActions={
          canSteerNow && hasDraft ? (
            <button
              type="button"
              className="inbox-btn agent-chat-send-btn"
              disabled={
                composerDisabled ||
                !hasDraft ||
                isDraftTooLong ||
                isSteerPendingForActive
              }
              onClick={onSteerClick}
            >
              {isSteerPendingForActive ? "Steering..." : "Steer"}
            </button>
          ) : null
        }
        trailingActions={
          activeTurn ? (
            <button
              type="button"
              className="inbox-btn inbox-btn-warning agent-chat-send-btn"
              disabled={isInterruptPendingForActive}
              onClick={onInterruptClick}
            >
              {isInterruptPendingForActive ? "Stopping..." : "Stop"}
            </button>
          ) : null
        }
      />

      <ChatDockActions {...dockActions} />
    </div>
  );
}
