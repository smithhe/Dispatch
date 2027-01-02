import { useEffect, useLayoutEffect, useMemo } from "react";
import { messageByteLength } from "../../components/ErrorBanner";
import type { CommsRoomSummary } from "../../types";
import type { RoomActions } from "./useRoomActions";
import type { RoomComposerState } from "./useRoomComposerState";

/** The open room's draft, and the height and caret of the textarea that shows it. */
export function useComposerDraft({
  composer,
  activeRoom,
  postMessageMutation,
}: {
  composer: RoomComposerState;
  activeRoom: CommsRoomSummary | null;
  postMessageMutation: RoomActions["postMessageMutation"];
}) {
  const { draftsByRoom, composerRef, composerCaret, pendingCaretRef } = composer;

  const activeDraft = activeRoom ? (draftsByRoom[activeRoom.id] ?? "") : "";
  const draftBytes = useMemo(() => messageByteLength(activeDraft), [activeDraft]);
  const isSendingInActiveRoom = Boolean(
    activeRoom &&
      postMessageMutation.isPending &&
      postMessageMutation.variables?.roomId === activeRoom.id,
  );

  const composerDisabled = Boolean(
    !activeRoom ||
      activeRoom.status === "closed" ||
      isSendingInActiveRoom,
  );

  // Auto-grow room composer textarea smoothly between 68px and 220px (matching personal /chat).
  useEffect(() => {
    const el = composerRef.current;
    if (!el) return;
    el.style.height = "auto";
    if (el.scrollHeight > 0) {
      el.style.height = `${Math.min(Math.max(el.scrollHeight, 68), 220)}px`;
    }
  }, [activeRoom?.id, activeDraft]);

  // React puts the caret at the end when it sets the value; restore the intended spot.
  useLayoutEffect(() => {
    const caret = pendingCaretRef.current;
    if (caret === null) return;
    pendingCaretRef.current = null;
    composerRef.current?.setSelectionRange(caret, caret);
  });

  const caretIndex = Math.min(
    composerCaret ?? activeDraft.length,
    activeDraft.length,
  );

  return {
    activeDraft,
    draftBytes,
    isSendingInActiveRoom,
    composerDisabled,
    caretIndex,
  };
}

export type ComposerDraft = ReturnType<typeof useComposerDraft>;
