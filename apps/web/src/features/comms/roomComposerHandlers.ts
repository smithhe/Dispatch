import type { FormEvent, KeyboardEvent } from "react";
import type { SlashPaletteEntry } from "../../components/ChatComposer";
import {
  MAX_MESSAGE_BYTES,
  messageByteLength,
  trimMessage,
} from "../../components/ErrorBanner";
import {
  extractMentionedAgentIds,
  mentionProblem,
  type MentionParticipant,
} from "../../lib/mentions";
import type {
  CommsParticipantItem,
  CommsRoomDetailResponse,
  CommsRoomSummary,
} from "../../types";
import { COMMS_HELP_HINT_TEXT } from "./roomSlashCommands";
import type { CloseConfirmState } from "./useCloseConfirm";
import type { ComposerDraft } from "./useComposerDraft";
import type { MentionPalette } from "./useMentionPalette";
import type { RoomActions } from "./useRoomActions";
import type { RoomComposerState } from "./useRoomComposerState";
import type { SlashPalette } from "./useSlashPalette";

/** Sending, room commands, and the keyboard of the room composer. Holds no state of its own. */
export function createRoomComposerHandlers({
  detail,
  effectiveRoomId,
  activeParticipants,
  knownRoomMentionAgents,
  composer,
  draft,
  slash,
  mention,
  actions,
  closeConfirm,
  scrollTranscriptToBottom,
}: {
  detail: CommsRoomDetailResponse | null;
  effectiveRoomId: string | null;
  activeParticipants: CommsParticipantItem[];
  knownRoomMentionAgents: MentionParticipant[];
  composer: RoomComposerState;
  draft: ComposerDraft;
  slash: SlashPalette;
  mention: MentionPalette;
  actions: RoomActions;
  closeConfirm: CloseConfirmState;
  scrollTranscriptToBottom: () => void;
}) {
  const activeRoom = detail?.room ?? null;
  const {
    draftsByRoom,
    setRoomDraft,
    clearRoomDraft,
    setCommandNoticeByRoom,
    clearCommandNotice,
    setSlashPaletteManualOpen,
    setSlashDismissedDraft,
    slashActiveIndex,
    setSlashActiveIndex,
    composerRef,
    placeComposerCaret,
    setMentionHighlight,
  } = composer;
  const { activeDraft, caretIndex } = draft;
  const {
    slashTriggerMatch,
    slashQuery,
    roomCommandsAvailable,
    filteredSlashEntries,
    slashPaletteOpen,
  } = slash;
  const {
    mentionPaletteOpen,
    mentionEntries,
    selectableMentionIndexes,
    mentionActiveIndex,
    dismissMentionQuery,
    applyMentionEntry,
  } = mention;
  const { postMessageMutation, pauseMutation, continueMutation, isBusyAction } =
    actions;
  const { setCloseConfirmRoomId, setCloseConfirmRequests } = closeConfirm;

  function executeRoomSlashCommand(
    commandName: string,
    room: CommsRoomSummary,
  ): boolean {
    const normalized = commandName.toLowerCase();
    setCloseConfirmRoomId(null);
    switch (normalized) {
      case "pause": {
        clearRoomDraft(room.id);
        setSlashPaletteManualOpen(false);
        setSlashDismissedDraft(null);
        if (room.status === "active") {
          clearCommandNotice(room.id);
          if (!isBusyAction) {
            pauseMutation.mutate(room.id);
          }
        } else {
          setCommandNoticeByRoom((prev) => ({
            ...prev,
            [room.id]:
              room.status === "paused"
                ? "Room is already paused."
                : "Only active rooms can be paused.",
          }));
        }
        return true;
      }
      case "continue": {
        clearRoomDraft(room.id);
        setSlashPaletteManualOpen(false);
        setSlashDismissedDraft(null);
        if (room.status === "paused" || room.status === "needs_owner_input") {
          clearCommandNotice(room.id);
          if (!isBusyAction) {
            continueMutation.mutate(room.id);
          }
        } else {
          setCommandNoticeByRoom((prev) => ({
            ...prev,
            [room.id]: "Room is already active.",
          }));
        }
        return true;
      }
      case "close": {
        clearRoomDraft(room.id);
        setSlashPaletteManualOpen(false);
        setSlashDismissedDraft(null);
        clearCommandNotice(room.id);
        // Closing cannot be undone, so a command typed or picked by mistake must not do it.
        if (room.status !== "closed") {
          setCloseConfirmRoomId(room.id);
          setCloseConfirmRequests((count) => count + 1);
        }
        return true;
      }
      case "help": {
        clearRoomDraft(room.id);
        setSlashPaletteManualOpen(false);
        setSlashDismissedDraft(null);
        setCommandNoticeByRoom((prev) => ({
          ...prev,
          [room.id]: COMMS_HELP_HINT_TEXT,
        }));
        return true;
      }
      case "skills": {
        clearRoomDraft(room.id);
        setSlashDismissedDraft(null);
        setSlashPaletteManualOpen(true);
        composerRef.current?.focus();
        return true;
      }
      default:
        return false;
    }
  }

  function applySlashEntry(entry: SlashPaletteEntry) {
    if (!activeRoom || activeRoom.status === "closed") return;
    if (
      entry.kind === "command" &&
      roomCommandsAvailable &&
      executeRoomSlashCommand(entry.name, activeRoom)
    ) {
      if (entry.name.toLowerCase() !== "close") {
        composerRef.current?.focus();
      }
      return;
    }
    const inserted = `/${entry.name} `;
    // Replace the whole /token at the caret, or append when there is none.
    const head = slashTriggerMatch
      ? activeDraft.slice(0, caretIndex - slashQuery.length - 1)
      : activeDraft.replace(/(\S)$/, "$1 ");
    const tail = slashTriggerMatch
      ? activeDraft.slice(caretIndex).replace(/^[a-zA-Z0-9_.:-]* ?/, "")
      : "";
    setRoomDraft(activeRoom.id, head + inserted + tail);
    setSlashPaletteManualOpen(false);
    setSlashDismissedDraft(null);
    placeComposerCaret(head.length + inserted.length);
  }

  function handleSendMessage(e?: FormEvent) {
    e?.preventDefault();
    if (
      !detail ||
      detail.room.id !== effectiveRoomId ||
      detail.room.status === "closed"
    ) {
      return;
    }
    const targetRoom = detail.room;
    const targetRoomId = targetRoom.id;
    const isSendingForRoom =
      postMessageMutation.isPending &&
      postMessageMutation.variables?.roomId === targetRoomId;
    const content = trimMessage(draftsByRoom[targetRoomId] ?? "");
    if (!content) return;

    const commandMatch = /^\/(pause|continue|close|help|skills)$/i.exec(
      content,
    );
    if (commandMatch?.[1]) {
      executeRoomSlashCommand(commandMatch[1], targetRoom);
      return;
    }

    if (
      targetRoom.status === "paused" ||
      isSendingForRoom ||
      messageByteLength(content) > MAX_MESSAGE_BYTES ||
      mentionProblem(content, activeParticipants, knownRoomMentionAgents)
    ) {
      return;
    }
    setSlashPaletteManualOpen(false);
    setSlashDismissedDraft(null);
    setCloseConfirmRoomId(null);
    dismissMentionQuery();
    clearCommandNotice(targetRoomId);
    scrollTranscriptToBottom();
    postMessageMutation.mutate({
      roomId: targetRoomId,
      content,
      mentioned_agent_ids: extractMentionedAgentIds(
        content,
        activeParticipants,
        knownRoomMentionAgents,
      ),
    });
  }

  function handleComposerKeyDown(e: KeyboardEvent<HTMLTextAreaElement>) {
    if (mentionPaletteOpen && !e.nativeEvent.isComposing) {
      if (e.key === "Escape") {
        e.preventDefault();
        dismissMentionQuery();
        return;
      }
      if (mentionEntries.length > 0) {
        if (e.key === "ArrowDown" || e.key === "ArrowUp") {
          e.preventDefault();
          const count = selectableMentionIndexes.length;
          if (count > 0) {
            const step = e.key === "ArrowDown" ? 1 : count - 1;
            const position =
              selectableMentionIndexes.indexOf(mentionActiveIndex);
            setMentionHighlight(
              selectableMentionIndexes[(position + step) % count] ?? 0,
            );
          }
          return;
        }
        if ((e.key === "Tab" || e.key === "Enter") && !e.shiftKey) {
          // At the cap with nothing selectable, stay put rather than send a half-typed name.
          e.preventDefault();
          const chosen = mentionEntries[mentionActiveIndex];
          if (chosen) {
            applyMentionEntry(chosen);
          }
          return;
        }
      }
    }
    if (slashPaletteOpen && filteredSlashEntries.length > 0) {
      if (e.key === "ArrowDown") {
        e.preventDefault();
        setSlashActiveIndex((idx) => (idx + 1) % filteredSlashEntries.length);
        return;
      }
      if (e.key === "ArrowUp") {
        e.preventDefault();
        setSlashActiveIndex(
          (idx) =>
            (idx - 1 + filteredSlashEntries.length) %
            filteredSlashEntries.length,
        );
        return;
      }
      if (
        e.key === "Tab" ||
        (e.key === "Enter" && !e.shiftKey && !e.nativeEvent.isComposing)
      ) {
        e.preventDefault();
        const chosen =
          filteredSlashEntries[slashActiveIndex] ?? filteredSlashEntries[0];
        if (chosen) {
          applySlashEntry(chosen);
        }
        return;
      }
    }
    if (e.key === "Escape" && slashPaletteOpen) {
      e.preventDefault();
      setSlashPaletteManualOpen(false);
      setSlashDismissedDraft(activeDraft);
      return;
    }
    if (e.key === "Enter" && !e.shiftKey && !e.nativeEvent.isComposing) {
      e.preventDefault();
      handleSendMessage();
    }
  }

  return { applySlashEntry, handleSendMessage, handleComposerKeyDown };
}

export type RoomComposerHandlers = ReturnType<typeof createRoomComposerHandlers>;
