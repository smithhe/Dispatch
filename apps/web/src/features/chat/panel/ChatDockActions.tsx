import type { ComponentPropsWithoutRef, FormEvent, RefObject } from "react";
import { ActionIcon, type ActionIconName } from "../../../components/ActionIcon";
import type { SnoozePreset } from "../../../lib/chatRuntime";
import type { AgentChatSessionSummary } from "../../../types";

/** Session action beside the composer: icon-only there, labelled in the narrow-screen strip. */
export function DockAction({
  icon,
  label,
  isOn = false,
  ...button
}: {
  icon: ActionIconName;
  label: string;
  isOn?: boolean;
} & Omit<ComponentPropsWithoutRef<"button">, "children" | "className">) {
  return (
    <button
      {...button}
      type="button"
      className={`agent-chat-dock-btn${isOn ? " is-on" : ""}`}
      aria-label={label}
      title={label}
    >
      <ActionIcon name={icon} />
      <span className="agent-chat-dock-btn-label">{label}</span>
    </button>
  );
}

export interface ChatDockActionsProps {
  headingId: string;
  activeSession: AgentChatSessionSummary;
  isScopeArchived: boolean;
  isSessionArchived: boolean;
  isSnoozed: boolean;
  isTurnBusy: boolean;
  isUpdatePendingForActive: boolean;
  snoozeMenuOpen: boolean;
  snoozeWrapRef: RefObject<HTMLDivElement | null>;
  customSnoozeDraft: string;
  customSnoozeError: string | null;
  onStartRename: () => void;
  onTogglePin: () => void;
  onToggleSnoozeMenu: () => void;
  onApplySnooze: (preset: SnoozePreset) => void;
  onCustomSnoozeDraftChange: (value: string) => void;
  onApplyCustomSnooze: (event: FormEvent) => void;
  onClearSnooze: () => void;
  onToggleArchive: () => void;
}

export function ChatDockActions({
  headingId,
  activeSession,
  isScopeArchived,
  isSessionArchived,
  isSnoozed,
  isTurnBusy,
  isUpdatePendingForActive,
  snoozeMenuOpen,
  snoozeWrapRef,
  customSnoozeDraft,
  customSnoozeError,
  onStartRename,
  onTogglePin,
  onToggleSnoozeMenu,
  onApplySnooze,
  onCustomSnoozeDraftChange,
  onApplyCustomSnooze,
  onClearSnooze,
  onToggleArchive,
}: ChatDockActionsProps) {
  return (
    <div
      className="agent-chat-dock-actions"
      role="group"
      aria-label="Chat actions"
    >
      <DockAction
        icon="rename"
        label="Rename"
        disabled={isScopeArchived || isUpdatePendingForActive}
        onClick={onStartRename}
      />
      <DockAction
        icon="pin"
        label={activeSession.pinned ? "Unpin" : "Pin"}
        isOn={activeSession.pinned}
        disabled={isScopeArchived || isUpdatePendingForActive}
        onClick={onTogglePin}
      />
      {activeSession.status === "active" && !isScopeArchived ? (
        <div className="chat-snooze-wrap" ref={snoozeWrapRef}>
          <DockAction
            icon="snooze"
            label={isSnoozed ? "Snoozed" : "Snooze"}
            isOn={isSnoozed}
            aria-haspopup="menu"
            aria-expanded={snoozeMenuOpen}
            disabled={isUpdatePendingForActive}
            onClick={onToggleSnoozeMenu}
          />
          {snoozeMenuOpen ? (
            <div
              className="chat-snooze-menu"
              role="menu"
              aria-label="Snooze thread"
            >
              <button
                type="button"
                role="menuitem"
                className="chat-snooze-item"
                onClick={() => onApplySnooze("1h")}
              >
                1 hour
              </button>
              <button
                type="button"
                role="menuitem"
                className="chat-snooze-item"
                onClick={() => onApplySnooze("4h")}
              >
                4 hours
              </button>
              <button
                type="button"
                role="menuitem"
                className="chat-snooze-item"
                onClick={() => onApplySnooze("tomorrow")}
              >
                Tomorrow (9:00 AM)
              </button>
              <div className="chat-menu-divider" role="separator" />
              <form
                className="chat-snooze-custom-form"
                onSubmit={onApplyCustomSnooze}
              >
                <label
                  htmlFor={`${headingId}-custom-snooze`}
                  className="chat-snooze-custom-label"
                >
                  Custom time
                </label>
                <input
                  id={`${headingId}-custom-snooze`}
                  type="datetime-local"
                  className="field-input inbox-field-control chat-snooze-custom-input"
                  value={customSnoozeDraft}
                  onChange={(e) => onCustomSnoozeDraftChange(e.target.value)}
                />
                {customSnoozeError ? (
                  <div className="form-error" role="alert">
                    {customSnoozeError}
                  </div>
                ) : null}
                <button
                  type="submit"
                  className="inbox-btn inbox-btn-primary roster-btn-sm"
                  disabled={isUpdatePendingForActive}
                >
                  Set Snooze
                </button>
              </form>
              {isSnoozed ? (
                <>
                  <div className="chat-menu-divider" role="separator" />
                  <button
                    type="button"
                    role="menuitem"
                    className="chat-snooze-item is-clear"
                    onClick={onClearSnooze}
                  >
                    Clear snooze
                  </button>
                </>
              ) : null}
            </div>
          ) : null}
        </div>
      ) : null}
      <DockAction
        icon={isSessionArchived ? "restore" : "archive"}
        label={isSessionArchived ? "Restore" : "Archive"}
        disabled={
          isUpdatePendingForActive ||
          isTurnBusy ||
          (isScopeArchived && activeSession.status === "archived")
        }
        onClick={onToggleArchive}
      />
    </div>
  );
}
