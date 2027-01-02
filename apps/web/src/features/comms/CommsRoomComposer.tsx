import { ChatComposer } from "../../components/ChatComposer";
import { MAX_MESSAGE_BYTES, trimMessage } from "../../components/ErrorBanner";
import {
  MAX_MENTIONS,
  mentionProblem,
  type MentionParticipant,
} from "../../lib/mentions";
import type { CommsParticipantItem, CommsRoomSummary } from "../../types";
import type { RoomComposerHandlers } from "./roomComposerHandlers";
import type { ComposerDraft } from "./useComposerDraft";
import type { MentionPalette } from "./useMentionPalette";
import type { RoomComposerState } from "./useRoomComposerState";
import type { SlashPalette } from "./useSlashPalette";

/** Unified Chime-In Composer (matches personal /chat without context management) */
export function CommsRoomComposer({
  activeRoom,
  activeParticipants,
  knownRoomMentionAgents,
  composer,
  draft,
  slash,
  mention,
  handlers,
  isBusyAction,
}: {
  activeRoom: CommsRoomSummary;
  activeParticipants: CommsParticipantItem[];
  knownRoomMentionAgents: MentionParticipant[];
  composer: RoomComposerState;
  draft: ComposerDraft;
  slash: SlashPalette;
  mention: MentionPalette;
  handlers: RoomComposerHandlers;
  isBusyAction: boolean;
}) {
  const {
    setRoomDraft,
    commandNoticeByRoom,
    clearCommandNotice,
    slashPaletteManualOpen,
    setSlashPaletteManualOpen,
    slashDismissedDraft,
    setSlashDismissedDraft,
    slashActiveIndex,
    setSlashActiveIndex,
    composerRef,
    composerWrapRef,
    setComposerCaret,
    mentionDismissal,
    setMentionDismissal,
    setMentionHighlight,
  } = composer;
  const { activeDraft, draftBytes, isSendingInActiveRoom } = draft;
  const { slashQuery, filteredSlashEntries, slashPaletteOpen } = slash;
  const {
    mentionQuery,
    mentionPaletteOpen,
    mentionEntries,
    mentionCapReached,
    mentionActiveIndex,
    dismissMentionQuery,
    applyMentionEntry,
  } = mention;
  const { applySlashEntry, handleSendMessage, handleComposerKeyDown } = handlers;

  const activeCommandNotice = commandNoticeByRoom[activeRoom.id] ?? null;
  const trimmedDraft = trimMessage(activeDraft);
  const draftIsRoomCommand =
    /^\/(pause|continue|close|help|skills)$/i.test(
      trimmedDraft,
    );
  const draftMentionProblem = mentionProblem(
    trimmedDraft,
    activeParticipants,
    knownRoomMentionAgents,
  );
  const sendDisabled =
    isSendingInActiveRoom ||
    draftBytes === 0 ||
    draftBytes > MAX_MESSAGE_BYTES ||
    (activeRoom.status === "paused" && !draftIsRoomCommand) ||
    (draftIsRoomCommand && isBusyAction) ||
    draftMentionProblem !== null;

  return (
    <ChatComposer
      wrapRef={composerWrapRef}
      textareaRef={composerRef}
      formLabel="Chime in to room"
      textareaLabel="Room message"
      placeholder={
        activeRoom.status === "paused"
          ? "Room is paused — type /continue to resume or /close to close room"
          : "Message the room — type @ to mention an agent, or / for commands"
      }
      value={activeDraft}
      valueBytes={draftBytes}
      disabled={isSendingInActiveRoom}
      onCaretChange={setComposerCaret}
      onValueChange={(nextVal, caret) => {
        setRoomDraft(activeRoom.id, nextVal);
        setComposerCaret(caret);
        // Forget a closed query once the text it covered is gone.
        if (
          mentionDismissal &&
          !nextVal.startsWith(
            `@${mentionDismissal.query}`,
            mentionDismissal.start,
          )
        ) {
          setMentionDismissal(null);
        }
        if (slashDismissedDraft !== null) {
          setSlashDismissedDraft(null);
        }
        if (
          slashPaletteManualOpen &&
          !/(?:^|\s)\/[a-zA-Z0-9_.:-]*$/.test(
            nextVal.slice(0, caret),
          )
        ) {
          setSlashPaletteManualOpen(false);
        }
      }}
      onKeyDown={handleComposerKeyDown}
      onSubmit={handleSendMessage}
      slash={{
        open: slashPaletteOpen,
        query: slashQuery,
        entries: filteredSlashEntries,
        activeIndex: slashActiveIndex,
        onActiveIndexChange: setSlashActiveIndex,
        onSelect: applySlashEntry,
        onToggle: () => {
          if (slashPaletteOpen) {
            setSlashPaletteManualOpen(false);
            setSlashDismissedDraft(activeDraft);
          } else {
            setSlashDismissedDraft(null);
            setSlashPaletteManualOpen(true);
          }
          // Commands was asked for explicitly, so a half-typed @ gives way.
          dismissMentionQuery();
          composerRef.current?.focus();
        },
      }}
      mention={{
        open: mentionPaletteOpen,
        query: mentionQuery?.query ?? "",
        entries: mentionEntries,
        activeIndex: mentionActiveIndex,
        note: mentionCapReached
          ? `Max ${MAX_MENTIONS} mentions per message`
          : undefined,
        onActiveIndexChange: setMentionHighlight,
        onSelect: applyMentionEntry,
      }}
      sendLabel={isSendingInActiveRoom ? "Sending..." : "Send"}
      sendDisabled={sendDisabled}
      notices={
        <>
          {activeCommandNotice ? (
            <div
              className="agent-chat-notice comms-command-notice"
              role="status"
            >
              <span>{activeCommandNotice}</span>
              <button
                type="button"
                className="inbox-banner-dismiss"
                aria-label="Dismiss command notice"
                onClick={() => clearCommandNotice(activeRoom.id)}
              >
                ×
              </button>
            </div>
          ) : null}
          {draftMentionProblem ? (
            <div className="form-error" role="alert">
              {draftMentionProblem}
            </div>
          ) : null}
        </>
      }
    />
  );
}
