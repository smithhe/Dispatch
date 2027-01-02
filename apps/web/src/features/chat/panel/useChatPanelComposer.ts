import {
  useCallback,
  useEffect,
  useMemo,
  useRef,
  useState,
  type FormEvent,
  type KeyboardEvent as ReactKeyboardEvent,
} from "react";
import type { SlashPaletteEntry } from "../../../components/ChatComposer";
import { trimMessage } from "../../../components/ErrorBanner";
import type {
  AgentChatSessionSummary,
  ChatSkillsCatalogResponse,
} from "../../../types";
import {
  FALLBACK_CHAT_SKILLS_CATALOG,
  SLASH_REPLACE_PATTERN,
  SLASH_TRAILING_PATTERN,
  SLASH_TRIGGER_PATTERN,
  buildSlashCatalogEntries,
  filterSlashEntries,
  type FocusComposerRequest,
} from "./chatPanelModel";

export interface UseChatPanelComposerOptions {
  activeSession: AgentChatSessionSummary | null;
  activeSessionId: string | null;
  isScopeArchived: boolean;
  isTranscriptReady: boolean;
  composerDisabled: boolean;
  isClientSendPending: boolean;
  isSteerPendingForActive: boolean;
  isDraftTooLong: boolean;
  messageDraft: string;
  setMessageDraft: (next: string | ((prev: string) => string)) => void;
  skillsCatalog: ChatSkillsCatalogResponse | undefined;
  focusComposerRequest: FocusComposerRequest | null;
  internalFocusRequest: FocusComposerRequest | null;
  onSendMessage: (content: string) => boolean;
  onSteerTurn: (content: string) => boolean;
  onTriggerCompact: () => boolean;
}

export function useChatPanelComposer({
  activeSession,
  activeSessionId,
  isScopeArchived,
  isTranscriptReady,
  composerDisabled,
  isClientSendPending,
  isSteerPendingForActive,
  isDraftTooLong,
  messageDraft,
  setMessageDraft,
  skillsCatalog,
  focusComposerRequest,
  internalFocusRequest,
  onSendMessage,
  onSteerTurn,
  onTriggerCompact,
}: UseChatPanelComposerOptions) {
  const composerTextareaRef = useRef<HTMLTextAreaElement | null>(null);
  const composerWrapRef = useRef<HTMLDivElement | null>(null);
  const lastFocusedComposerKeyRef = useRef<string | null>(null);
  const [slashPaletteManualOpen, setSlashPaletteManualOpen] = useState(false);
  const [slashDismissedDraft, setSlashDismissedDraft] = useState<string | null>(
    null,
  );
  const [slashActiveIndex, setSlashActiveIndex] = useState(0);

  // Auto-grow composer textarea smoothly between 68px and 220px.
  useEffect(() => {
    const el = composerTextareaRef.current;
    if (!el) return;
    el.style.height = "auto";
    if (el.scrollHeight > 0) {
      el.style.height = `${Math.min(Math.max(el.scrollHeight, 68), 220)}px`;
    }
  }, [activeSessionId, messageDraft]);

  // Focus the composer input immediately when a newly created chat opens.
  const pendingComposerFocusKey =
    focusComposerRequest &&
    activeSessionId === focusComposerRequest.sessionId
      ? `ext:${focusComposerRequest.seq}:${focusComposerRequest.sessionId}`
      : internalFocusRequest &&
          activeSessionId === internalFocusRequest.sessionId
        ? `int:${internalFocusRequest.seq}:${internalFocusRequest.sessionId}`
        : null;

  useEffect(() => {
    if (
      !pendingComposerFocusKey ||
      lastFocusedComposerKeyRef.current === pendingComposerFocusKey
    ) {
      return;
    }
    const el = composerTextareaRef.current;
    if (!el || el.disabled) {
      return;
    }
    lastFocusedComposerKeyRef.current = pendingComposerFocusKey;
    el.focus();
    const rafId = window.requestAnimationFrame(() => {
      if (
        composerTextareaRef.current &&
        !composerTextareaRef.current.disabled
      ) {
        composerTextareaRef.current.focus();
      }
    });
    return () => window.cancelAnimationFrame(rafId);
  }, [pendingComposerFocusKey, composerDisabled, activeSession?.id]);

  // Slash command & skills palette computation.
  const slashTriggerMatch = useMemo(() => {
    if (composerDisabled) return null;
    return SLASH_TRIGGER_PATTERN.exec(messageDraft);
  }, [composerDisabled, messageDraft]);

  const slashQuery = slashTriggerMatch ? slashTriggerMatch[1] ?? "" : "";
  const slashPaletteOpen =
    !composerDisabled &&
    (slashPaletteManualOpen ||
      (slashTriggerMatch !== null && slashDismissedDraft !== messageDraft));

  const slashCatalogEntries = useMemo<SlashPaletteEntry[]>(
    () => buildSlashCatalogEntries(skillsCatalog ?? FALLBACK_CHAT_SKILLS_CATALOG),
    [skillsCatalog],
  );

  const filteredSlashEntries = useMemo(
    () => filterSlashEntries(slashCatalogEntries, slashQuery),
    [slashCatalogEntries, slashQuery],
  );

  // Reset active highlight when filter query changes or palette closes.
  useEffect(() => {
    setSlashActiveIndex(0);
  }, [slashQuery, slashPaletteOpen]);

  // Dismiss slash palette on outside pointerdown.
  useEffect(() => {
    if (!slashPaletteOpen) return;
    function onPointerDown(event: PointerEvent) {
      if (
        composerWrapRef.current &&
        !composerWrapRef.current.contains(event.target as Node)
      ) {
        setSlashPaletteManualOpen(false);
        setSlashDismissedDraft(messageDraft);
      }
    }
    document.addEventListener("pointerdown", onPointerDown);
    return () => document.removeEventListener("pointerdown", onPointerDown);
  }, [messageDraft, slashPaletteOpen]);

  function handleCompactClick() {
    if (onTriggerCompact()) {
      setSlashPaletteManualOpen(false);
      setSlashDismissedDraft(null);
    }
  }

  function applySlashEntry(entry: SlashPaletteEntry) {
    if (entry.kind === "command" && entry.name === "compact") {
      setMessageDraft((prev) =>
        prev.replace(SLASH_TRAILING_PATTERN, "").trimStart(),
      );
      handleCompactClick();
      composerTextareaRef.current?.focus();
      return;
    }
    if (entry.kind === "command" && entry.name === "skills") {
      setMessageDraft((prev) =>
        prev.replace(SLASH_TRAILING_PATTERN, "").trimStart(),
      );
      setSlashDismissedDraft(null);
      setSlashPaletteManualOpen(true);
      composerTextareaRef.current?.focus();
      return;
    }
    // Skill invocation: insert `/<skill-name> ` cleanly into composer and focus.
    setMessageDraft((prev) => {
      if (SLASH_TRAILING_PATTERN.test(prev)) {
        return prev.replace(SLASH_REPLACE_PATTERN, `$1/${entry.name} `);
      }
      const prefix = prev.length > 0 && !/\s$/.test(prev) ? `${prev} ` : prev;
      return `${prefix}/${entry.name} `;
    });
    setSlashPaletteManualOpen(false);
    setSlashDismissedDraft(null);
    composerTextareaRef.current?.focus();
  }

  function sendAndClosePalette(content: string) {
    if (onSendMessage(content)) {
      setSlashPaletteManualOpen(false);
      setSlashDismissedDraft(null);
    }
  }

  function handleSendSubmit(event?: FormEvent) {
    event?.preventDefault();
    if (
      !activeSession ||
      !isTranscriptReady ||
      isClientSendPending ||
      isSteerPendingForActive
    ) {
      return;
    }
    const trimmed = trimMessage(messageDraft);
    if (!trimmed || isDraftTooLong) {
      return;
    }
    if (
      isScopeArchived ||
      activeSession.status === "archived" ||
      activeSession.agent_status === "disabled"
    ) {
      return;
    }
    if (trimmed === "/compact") {
      setMessageDraft("");
      handleCompactClick();
      return;
    }
    if (trimmed === "/skills") {
      setMessageDraft("");
      setSlashDismissedDraft(null);
      setSlashPaletteManualOpen(true);
      composerTextareaRef.current?.focus();
      return;
    }
    sendAndClosePalette(trimmed);
  }

  function handleSteerClick() {
    const trimmed = trimMessage(messageDraft);
    if (onSteerTurn(trimmed)) {
      setSlashPaletteManualOpen(false);
    }
  }

  function handleComposerKeyDown(
    event: ReactKeyboardEvent<HTMLTextAreaElement>,
  ) {
    if (slashPaletteOpen && filteredSlashEntries.length > 0) {
      if (event.key === "ArrowDown") {
        event.preventDefault();
        setSlashActiveIndex((idx) => (idx + 1) % filteredSlashEntries.length);
        return;
      }
      if (event.key === "ArrowUp") {
        event.preventDefault();
        setSlashActiveIndex(
          (idx) =>
            (idx - 1 + filteredSlashEntries.length) %
            filteredSlashEntries.length,
        );
        return;
      }
      if (
        event.key === "Tab" ||
        (event.key === "Enter" && !event.shiftKey && !event.nativeEvent.isComposing)
      ) {
        event.preventDefault();
        const chosen =
          filteredSlashEntries[slashActiveIndex] ?? filteredSlashEntries[0];
        if (chosen) {
          applySlashEntry(chosen);
        }
        return;
      }
    }
    if (event.key === "Escape" && slashPaletteOpen) {
      event.preventDefault();
      setSlashPaletteManualOpen(false);
      setSlashDismissedDraft(messageDraft);
      return;
    }
    if (
      event.key === "Enter" &&
      !event.shiftKey &&
      !event.nativeEvent.isComposing
    ) {
      event.preventDefault();
      handleSendSubmit(event);
    }
  }

  function handleDraftChange(nextVal: string) {
    setMessageDraft(nextVal);
    if (slashDismissedDraft !== null) {
      setSlashDismissedDraft(null);
    }
    if (slashPaletteManualOpen && !SLASH_TRAILING_PATTERN.test(nextVal)) {
      setSlashPaletteManualOpen(false);
    }
  }

  function toggleSlashPalette() {
    if (slashPaletteOpen) {
      setSlashPaletteManualOpen(false);
      setSlashDismissedDraft(messageDraft);
    } else {
      setSlashDismissedDraft(null);
      setSlashPaletteManualOpen(true);
    }
    composerTextareaRef.current?.focus();
  }

  const dismissSlashPaletteForDraft = useCallback(() => {
    setSlashPaletteManualOpen(false);
    setSlashDismissedDraft(messageDraft);
  }, [messageDraft]);

  const resetComposerTransientState = useCallback(() => {
    setSlashPaletteManualOpen(false);
    setSlashDismissedDraft(null);
    setSlashActiveIndex(0);
  }, []);

  const isSlashEscapeOpen =
    slashPaletteManualOpen ||
    (SLASH_TRAILING_PATTERN.test(messageDraft) &&
      slashDismissedDraft !== messageDraft);

  return {
    composerTextareaRef,
    composerWrapRef,
    slashQuery,
    slashPaletteOpen,
    filteredSlashEntries,
    slashActiveIndex,
    setSlashActiveIndex,
    isSlashEscapeOpen,
    dismissSlashPaletteForDraft,
    resetComposerTransientState,
    applySlashEntry,
    handleSendSubmit,
    handleRetrySend: sendAndClosePalette,
    handleSteerClick,
    handleCompactClick,
    handleComposerKeyDown,
    handleDraftChange,
    toggleSlashPalette,
  };
}
