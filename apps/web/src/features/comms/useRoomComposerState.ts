import { useRef, useState, type RefObject } from "react";

/** A mention query the owner closed, by Escape or by completing it. */
interface MentionDismissal {
  start: number;
  query: string;
  /** Completed mentions stay closed while the owner types on after them. */
  completed: boolean;
}

/** Drafts, palettes, and caret of the room composer. Drafts and notices are kept per room. */
export function useRoomComposerState({
  selectedRoomId,
  setSelectedRoomId,
  selectedRoomIdRef,
}: {
  selectedRoomId: string | null;
  setSelectedRoomId: (roomId: string) => void;
  selectedRoomIdRef: RefObject<string | null>;
}) {
  const [draftsByRoom, setDraftsByRoom] = useState<Record<string, string>>({});
  const [commandNoticeByRoom, setCommandNoticeByRoom] = useState<
    Record<string, string | null>
  >({});
  const [slashPaletteManualOpen, setSlashPaletteManualOpen] = useState(false);
  const [slashDismissedDraft, setSlashDismissedDraft] = useState<string | null>(
    null,
  );
  const [slashActiveIndex, setSlashActiveIndex] = useState(0);
  const composerRef = useRef<HTMLTextAreaElement | null>(null);
  const composerWrapRef = useRef<HTMLDivElement | null>(null);
  // Caret in the room composer; null until the owner types or clicks in this room.
  const [composerCaret, setComposerCaret] = useState<number | null>(null);
  const pendingCaretRef = useRef<number | null>(null);
  const [mentionDismissal, setMentionDismissal] =
    useState<MentionDismissal | null>(null);
  const [mentionHighlight, setMentionHighlight] = useState(0);
  const pendingFocusRoomRef = useRef<string | null>(null);

  function setRoomDraft(roomId: string, value: string) {
    if (selectedRoomId !== roomId) {
      setSelectedRoomId(roomId);
    }
    setDraftsByRoom((prev) => ({ ...prev, [roomId]: value }));
  }

  /** Moves the caret once the pending draft change has rendered. */
  function placeComposerCaret(caret: number) {
    pendingCaretRef.current = caret;
    setComposerCaret(caret);
    composerRef.current?.focus();
  }

  function clearRoomDraft(roomId: string) {
    setDraftsByRoom((prev) => {
      if (!(roomId in prev)) return prev;
      const next = { ...prev };
      delete next[roomId];
      return next;
    });
    // Caret and closed @query describe the open room's draft, which may be another one.
    if (roomId === selectedRoomIdRef.current) {
      setComposerCaret(null);
      setMentionDismissal(null);
    }
  }

  function clearCommandNotice(roomId: string) {
    setCommandNoticeByRoom((prev) => {
      if (!prev[roomId]) return prev;
      const next = { ...prev };
      delete next[roomId];
      return next;
    });
  }

  return {
    draftsByRoom,
    setRoomDraft,
    clearRoomDraft,
    commandNoticeByRoom,
    setCommandNoticeByRoom,
    clearCommandNotice,
    slashPaletteManualOpen,
    setSlashPaletteManualOpen,
    slashDismissedDraft,
    setSlashDismissedDraft,
    slashActiveIndex,
    setSlashActiveIndex,
    composerRef,
    composerWrapRef,
    composerCaret,
    setComposerCaret,
    pendingCaretRef,
    placeComposerCaret,
    mentionDismissal,
    setMentionDismissal,
    mentionHighlight,
    setMentionHighlight,
    pendingFocusRoomRef,
  };
}

export type RoomComposerState = ReturnType<typeof useRoomComposerState>;
