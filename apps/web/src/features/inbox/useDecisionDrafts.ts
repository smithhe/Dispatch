import { useEffect, useId, useRef, useState, type KeyboardEvent } from "react";
import type { InboxCardItem, TerminalOutcome } from "../../types";

export interface ActionSuccess {
  message: string;
  /** Set when the resolved card came from an agent room the owner may want to open. */
  roomId?: string;
  /** The decision was saved, but the room never received it. */
  roomDeliveryFailed?: boolean;
}

/** Which reply form is open. With none open the card shows its decision buttons. */
type ReplyMode = "alternative" | "changes" | "question";

/** What the owner has typed or picked for the card on screen, and how their last answer went. */
export function useDecisionDrafts(activeCard: InboxCardItem | null) {
  const [selectedOption, setSelectedOption] = useState<string>("");
  // Separate drafts: text typed into a reply form can never become the Accept note.
  const [acceptNote, setAcceptNote] = useState<string>("");
  const [replyNote, setReplyNote] = useState<string>("");
  const [terminalOutcome, setTerminalOutcome] = useState<TerminalOutcome | "">(
    "",
  );
  const [replyMode, setReplyMode] = useState<ReplyMode | null>(null);
  const [noteOpen, setNoteOpen] = useState(false);
  const replyFormRef = useRef<HTMLFormElement | null>(null);
  const replyTriggerRefs = useRef<
    Partial<Record<ReplyMode, HTMLButtonElement | null>>
  >({});
  const fieldIdBase = useId();
  const [actionError, setActionError] = useState<string | null>(null);
  const [actionSuccess, setActionSuccess] = useState<ActionSuccess | null>(
    null,
  );

  const hasValidAlternative = Boolean(
    selectedOption && activeCard?.options.includes(selectedOption),
  );

  // Drafts belong to one card. Resetting them while rendering keeps the next card from ever
  // being on screen with them.
  const [draftsCardId, setDraftsCardId] = useState<string | null>(null);
  if (draftsCardId !== (activeCard?.id ?? null)) {
    setDraftsCardId(activeCard?.id ?? null);
    resetDrafts();
    setActionError(null);
  }

  // Move focus into a reply form as it opens so keyboard owners can answer at once.
  useEffect(() => {
    if (!replyMode) return;
    replyFormRef.current
      ?.querySelector<HTMLElement>("input, textarea")
      ?.focus();
  }, [replyMode]);

  /** Every reply form opens and closes blank, including the alternative picker. */
  function resetReplyDraft() {
    setReplyNote("");
    setSelectedOption("");
  }

  function resetDrafts() {
    resetReplyDraft();
    setAcceptNote("");
    setTerminalOutcome("");
    setReplyMode(null);
    setNoteOpen(false);
  }

  function toggleAcceptNote() {
    setAcceptNote("");
    setNoteOpen((open) => !open);
  }

  function openReply(mode: ReplyMode) {
    resetReplyDraft();
    setActionError(null);
    setActionSuccess(null);
    setReplyMode(mode);
  }

  function cancelReply() {
    const trigger = replyMode;
    resetReplyDraft();
    setActionError(null);
    setReplyMode(null);
    window.requestAnimationFrame(() => {
      if (trigger) {
        replyTriggerRefs.current[trigger]?.focus();
      }
    });
  }

  function handleReplyKeyDown(event: KeyboardEvent<HTMLFormElement>) {
    if (event.key === "Escape" && !event.nativeEvent.isComposing) {
      event.preventDefault();
      cancelReply();
    }
  }

  return {
    fieldIdBase,
    selectedOption,
    setSelectedOption,
    hasValidAlternative,
    acceptNote,
    setAcceptNote,
    replyNote,
    setReplyNote,
    terminalOutcome,
    setTerminalOutcome,
    replyMode,
    noteOpen,
    replyFormRef,
    replyTriggerRefs,
    actionError,
    setActionError,
    actionSuccess,
    setActionSuccess,
    resetDrafts,
    toggleAcceptNote,
    openReply,
    cancelReply,
    handleReplyKeyDown,
  };
}

export type DecisionDraftsState = ReturnType<typeof useDecisionDrafts>;
