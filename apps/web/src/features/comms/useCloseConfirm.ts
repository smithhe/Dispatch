import { useEffect, useId, useRef, useState, type RefObject } from "react";
import type { CommsRoomSummary } from "../../types";

export function useCloseConfirmState() {
  // The room that `/close` asked to close, until the owner confirms it.
  const [closeConfirmRoomId, setCloseConfirmRoomId] = useState<string | null>(
    null,
  );
  // Counts how often `/close` was used, since each time moves the focus to the question.
  const [closeConfirmRequests, setCloseConfirmRequests] = useState(0);
  const closeConfirmId = useId();
  const keepOpenBtnRef = useRef<HTMLButtonElement | null>(null);

  return {
    closeConfirmRoomId,
    setCloseConfirmRoomId,
    closeConfirmRequests,
    setCloseConfirmRequests,
    closeConfirmId,
    keepOpenBtnRef,
  };
}

export type CloseConfirmState = ReturnType<typeof useCloseConfirmState>;

/** Asks before `/close` closes the open room: moves the focus there, and lets Escape say no. */
export function useCloseConfirm({
  closeConfirm,
  activeRoom,
  composerRef,
  newRoomOpen,
  inviteOpen,
  mentionPaletteOpen,
  slashPaletteOpen,
}: {
  closeConfirm: CloseConfirmState;
  activeRoom: CommsRoomSummary | null;
  composerRef: RefObject<HTMLTextAreaElement | null>;
  newRoomOpen: boolean;
  inviteOpen: boolean;
  mentionPaletteOpen: boolean;
  slashPaletteOpen: boolean;
}) {
  const {
    closeConfirmRoomId,
    setCloseConfirmRoomId,
    closeConfirmRequests,
    keepOpenBtnRef,
  } = closeConfirm;

  function dismissCloseConfirm() {
    setCloseConfirmRoomId(null);
    composerRef.current?.focus();
  }

  // So that a second Enter keeps the room open, also when it was asked to close once more.
  useEffect(() => {
    if (closeConfirmRequests > 0) keepOpenBtnRef.current?.focus();
  }, [closeConfirmRequests]);

  const isConfirmingClose =
    activeRoom !== null &&
    activeRoom.status !== "closed" &&
    closeConfirmRoomId === activeRoom.id;
  // Escape also keeps the room open from the composer or anywhere else on the page, unless
  // there is something above the question for it to close first.
  const canEscapeCloseConfirm =
    isConfirmingClose &&
    !newRoomOpen &&
    !inviteOpen &&
    !mentionPaletteOpen &&
    !slashPaletteOpen;
  useEffect(() => {
    if (!canEscapeCloseConfirm) return;
    function onKeyDown(event: globalThis.KeyboardEvent) {
      if (
        event.key !== "Escape" ||
        event.defaultPrevented ||
        event.isComposing ||
        // The shell has dialogs of its own.
        document.querySelector('[role="dialog"][aria-modal="true"]')
      ) {
        return;
      }
      event.preventDefault();
      setCloseConfirmRoomId(null);
    }
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [canEscapeCloseConfirm]);

  return { isConfirmingClose, dismissCloseConfirm };
}
