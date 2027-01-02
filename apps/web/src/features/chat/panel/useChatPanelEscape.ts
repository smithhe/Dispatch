import { useEffect, type RefObject } from "react";

export interface UseChatPanelEscapeOptions {
  drawerRef: RefObject<HTMLElement | null>;
  variant: "drawer" | "embedded";
  activeDiffTurnId: string | null;
  activeRollbackConfirmTurnId: string | null;
  snoozeMenuOpen: boolean;
  isSlashEscapeOpen: boolean;
  renaming: boolean;
  creatingNew: boolean;
  onCloseDiff: () => void;
  onCancelRollbackConfirm: () => void;
  onCloseSnoozeMenu: () => void;
  onDismissSlashPalette: () => void;
  onCancelRename: () => void;
  onCancelNewChatForm: () => void;
  onCloseDrawer?: () => void;
}

/**
 * Single window Escape listener preserving the exact overlay dismissal priority:
 * diff drawer -> rollback confirm -> snooze menu -> slash palette -> rename -> new chat -> drawer close.
 */
export function useChatPanelEscape({
  drawerRef,
  variant,
  activeDiffTurnId,
  activeRollbackConfirmTurnId,
  snoozeMenuOpen,
  isSlashEscapeOpen,
  renaming,
  creatingNew,
  onCloseDiff,
  onCancelRollbackConfirm,
  onCloseSnoozeMenu,
  onDismissSlashPalette,
  onCancelRename,
  onCancelNewChatForm,
  onCloseDrawer,
}: UseChatPanelEscapeOptions) {
  useEffect(() => {
    function handleKeyDown(event: KeyboardEvent) {
      if (event.key !== "Escape" || event.defaultPrevented) {
        return;
      }
      const hasBlockingModal = Array.from(
        document.querySelectorAll('[role="dialog"][aria-modal="true"]'),
      ).some((el) => el !== drawerRef.current);
      if (hasBlockingModal) {
        return;
      }
      if (activeDiffTurnId) {
        event.preventDefault();
        onCloseDiff();
        return;
      }
      if (activeRollbackConfirmTurnId) {
        event.preventDefault();
        onCancelRollbackConfirm();
        return;
      }
      if (snoozeMenuOpen) {
        event.preventDefault();
        onCloseSnoozeMenu();
        return;
      }
      if (isSlashEscapeOpen) {
        event.preventDefault();
        onDismissSlashPalette();
        return;
      }
      if (renaming) {
        event.preventDefault();
        onCancelRename();
        return;
      }
      if (creatingNew) {
        event.preventDefault();
        onCancelNewChatForm();
        return;
      }
      if (variant === "drawer" && onCloseDrawer) {
        event.preventDefault();
        onCloseDrawer();
      }
    }
    window.addEventListener("keydown", handleKeyDown);
    return () => window.removeEventListener("keydown", handleKeyDown);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [
    activeDiffTurnId,
    activeRollbackConfirmTurnId,
    creatingNew,
    isSlashEscapeOpen,
    onCloseDrawer,
    onDismissSlashPalette,
    renaming,
    snoozeMenuOpen,
    variant,
  ]);
}
