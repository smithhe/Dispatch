import type { CSSProperties, FormEvent, RefObject } from "react";
import { createPortal } from "react-dom";
import {
  computeSnoozeUntilIso,
  isSessionAttentionOrUnread,
  isSessionSnoozed,
  type SnoozePreset,
} from "../../../lib/chatRuntime";
import type { AgentChatSessionSummary } from "../../../types";
import type { PortalMenuPosition } from "./chatHubModel";
import type { UpdateChatSessionPayload } from "./useChatHubRowActions";

const SNOOZE_PRESET_OPTIONS: readonly [SnoozePreset, string][] = [
  ["1h", "Snooze 1h"],
  ["4h", "Snooze 4h"],
  ["tomorrow", "Snooze Tomorrow"],
];

export interface ChatHubRowActionMenuProps {
  session: AgentChatSessionSummary | null;
  nowMs: number;
  menuPosition: PortalMenuPosition | null;
  portalMenuRef: RefObject<HTMLDivElement | null>;
  rowCustomSnoozeDraft: string;
  rowCustomSnoozeError: string | null;
  isUpdatingSession: boolean;
  onUpdateSession: (payload: UpdateChatSessionPayload) => void;
  onMarkSessionRead: (payload: { sessionId: string; readSeq?: number }) => void;
  onStartRenaming: (session: AgentChatSessionSummary) => void;
  onCustomSnoozeDraftChange: (value: string) => void;
  onCustomSnoozeSubmit: (event: FormEvent, sessionId: string) => void;
}

export function ChatHubRowActionMenu({
  session,
  nowMs,
  menuPosition,
  portalMenuRef,
  rowCustomSnoozeDraft,
  rowCustomSnoozeError,
  isUpdatingSession,
  onUpdateSession,
  onMarkSessionRead,
  onStartRenaming,
  onCustomSnoozeDraftChange,
  onCustomSnoozeSubmit,
}: ChatHubRowActionMenuProps) {
  if (!session || typeof document === "undefined") {
    return null;
  }

  const isSnoozed = isSessionSnoozed(session, nowMs);
  const needsAttention = isSessionAttentionOrUnread(session, nowMs);
  const portalStyle: CSSProperties | undefined = menuPosition
    ? {
        position: "fixed",
        left: `${menuPosition.left}px`,
        top:
          menuPosition.top !== undefined ? `${menuPosition.top}px` : undefined,
        bottom:
          menuPosition.bottom !== undefined
            ? `${menuPosition.bottom}px`
            : undefined,
        maxHeight: `${menuPosition.maxHeight}px`,
      }
    : undefined;

  return createPortal(
    <div
      ref={portalMenuRef}
      className="chat-hub-row-menu is-portal"
      role="menu"
      aria-label={`Actions for ${session.title}`}
      style={portalStyle}
    >
      <button
        type="button"
        role="menuitem"
        className="chat-snooze-item"
        onClick={() =>
          onUpdateSession({
            sessionId: session.id,
            pinned: !session.pinned,
          })
        }
      >
        {session.pinned ? "Unpin" : "Pin"}
      </button>
      <button
        type="button"
        role="menuitem"
        className="chat-snooze-item"
        onClick={() => onStartRenaming(session)}
      >
        Rename
      </button>
      {needsAttention ? (
        <button
          type="button"
          role="menuitem"
          className="chat-snooze-item"
          onClick={() =>
            onMarkSessionRead({
              sessionId: session.id,
              readSeq: session.latest_event_seq,
            })
          }
        >
          Mark Read
        </button>
      ) : (
        <button
          type="button"
          role="menuitem"
          className="chat-snooze-item"
          onClick={() =>
            onUpdateSession({
              sessionId: session.id,
              needs_attention: true,
            })
          }
        >
          Mark Unread
        </button>
      )}
      {session.status === "active" ? (
        <>
          <div className="chat-menu-divider" role="separator" />
          {SNOOZE_PRESET_OPTIONS.map(([preset, label]) => (
            <button
              key={preset}
              type="button"
              role="menuitem"
              className="chat-snooze-item"
              onClick={() =>
                onUpdateSession({
                  sessionId: session.id,
                  snoozed_until: computeSnoozeUntilIso(preset),
                })
              }
            >
              {label}
            </button>
          ))}
          <form
            className="chat-snooze-custom-form"
            onSubmit={(e) => onCustomSnoozeSubmit(e, session.id)}
          >
            <label
              htmlFor={`row-custom-snooze-${session.id}`}
              className="chat-snooze-custom-label"
            >
              Custom snooze
            </label>
            <input
              id={`row-custom-snooze-${session.id}`}
              type="datetime-local"
              className="field-input inbox-field-control chat-snooze-custom-input"
              value={rowCustomSnoozeDraft}
              onChange={(e) => onCustomSnoozeDraftChange(e.target.value)}
            />
            {rowCustomSnoozeError ? (
              <div className="form-error" role="alert">
                {rowCustomSnoozeError}
              </div>
            ) : null}
            <button
              type="submit"
              className="inbox-btn inbox-btn-primary roster-btn-sm"
              disabled={isUpdatingSession}
            >
              Set Snooze
            </button>
          </form>
          {isSnoozed ? (
            <button
              type="button"
              role="menuitem"
              className="chat-snooze-item is-clear"
              onClick={() =>
                onUpdateSession({
                  sessionId: session.id,
                  clear_snoozed_until: true,
                })
              }
            >
              Clear Snooze
            </button>
          ) : null}
        </>
      ) : null}
      <div className="chat-menu-divider" role="separator" />
      <button
        type="button"
        role="menuitem"
        className="chat-snooze-item"
        onClick={() =>
          onUpdateSession({
            sessionId: session.id,
            status: session.status === "archived" ? "active" : "archived",
          })
        }
      >
        {session.status === "archived" ? "Unarchive" : "Archive"}
      </button>
    </div>,
    document.body,
  );
}
