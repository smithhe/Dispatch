import { useEffect, useMemo } from "react";
import type { MentionPaletteEntry } from "../../components/ChatComposer";
import { formatAgentRoleLabel } from "../../lib/formatRole";
import {
  MAX_MENTIONS,
  completeMention,
  findActiveMentionQuery,
  findMentions,
  searchMentionParticipants,
  type MentionParticipant,
} from "../../lib/mentions";
import type { CommsParticipantItem, CommsRoomSummary } from "../../types";
import type { ComposerDraft } from "./useComposerDraft";
import type { RoomComposerState } from "./useRoomComposerState";

export function useMentionPalette({
  composer,
  draft,
  activeRoom,
  activeParticipants,
  knownRoomMentionAgents,
  slashPaletteOpen,
}: {
  composer: RoomComposerState;
  draft: ComposerDraft;
  activeRoom: CommsRoomSummary | null;
  activeParticipants: CommsParticipantItem[];
  knownRoomMentionAgents: MentionParticipant[];
  slashPaletteOpen: boolean;
}) {
  const {
    setRoomDraft,
    composerWrapRef,
    composerCaret,
    placeComposerCaret,
    mentionDismissal,
    setMentionDismissal,
    mentionHighlight,
    setMentionHighlight,
  } = composer;
  const { activeDraft, caretIndex, composerDisabled } = draft;

  // Inline @mention autocomplete. The slash palette wins when both could open.
  const mentionQuery = useMemo(
    () =>
      composerDisabled || composerCaret === null
        ? null
        : findActiveMentionQuery(activeDraft, caretIndex),
    [activeDraft, caretIndex, composerCaret, composerDisabled],
  );
  const mentionResults = useMemo(
    () =>
      mentionQuery
        ? searchMentionParticipants(mentionQuery.query, activeParticipants)
        : [],
    [activeParticipants, mentionQuery],
  );
  const mentionDismissed =
    mentionQuery !== null &&
    mentionDismissal !== null &&
    mentionDismissal.start === mentionQuery.start &&
    (mentionDismissal.completed
      ? mentionQuery.query.startsWith(mentionDismissal.query)
      : mentionQuery.query === mentionDismissal.query);
  const roomMentions = findMentions(
    activeDraft,
    activeParticipants,
    knownRoomMentionAgents,
  );
  // As in `@Lead,` or `@Lead's`: the text after the mention is not a search.
  const hasFinishedMention = roomMentions.some(
    (m) => m.start === mentionQuery?.start && m.end < caretIndex,
  );
  // A query with spaces that matches nobody is just prose, not a failed search.
  const mentionPaletteOpen =
    mentionQuery !== null &&
    !slashPaletteOpen &&
    !mentionDismissed &&
    activeParticipants.length > 0 &&
    (mentionResults.length > 0 ||
      (!/\s/.test(mentionQuery.query) && !hasFinishedMention));

  // The mention under the caret is being replaced, so it does not use up the cap.
  const otherMentionedIds = new Set(
    roomMentions
      .filter((m) => m.start !== mentionQuery?.start)
      .flatMap((m) => (m.agentIds.length === 1 ? m.agentIds : [])),
  );
  const mentionCapReached = otherMentionedIds.size >= MAX_MENTIONS;
  function completeActiveMention(participant: MentionParticipant) {
    return completeMention(
      activeDraft,
      mentionQuery ?? { start: caretIndex, query: "" },
      participant,
      activeParticipants,
      knownRoomMentionAgents,
    );
  }
  const mentionEntries = mentionResults.map<MentionPaletteEntry>((p) => ({
    agentId: p.agent_id,
    label: completeActiveMention(p).label,
    badge: formatAgentRoleLabel(p.agent_role),
    description: `${p.team_name}${p.is_team_lead ? " lead" : ""}${
      otherMentionedIds.has(p.agent_id) ? " · already mentioned" : ""
    }`,
    disabled: mentionCapReached && !otherMentionedIds.has(p.agent_id),
  }));
  const selectableMentionIndexes = mentionEntries.flatMap((entry, idx) =>
    entry.disabled ? [] : [idx],
  );
  const mentionActiveIndex = selectableMentionIndexes.includes(mentionHighlight)
    ? mentionHighlight
    : (selectableMentionIndexes[0] ?? -1);

  useEffect(() => {
    setMentionHighlight(0);
  }, [mentionQuery?.start, mentionQuery?.query, mentionPaletteOpen]);

  function dismissMentionQuery() {
    if (mentionQuery && !mentionDismissed) {
      setMentionDismissal({ ...mentionQuery, completed: false });
    }
  }

  function applyMentionEntry(entry: MentionPaletteEntry) {
    if (!activeRoom || !mentionQuery || entry.disabled) return;
    const participant = activeParticipants.find(
      (p) => p.agent_id === entry.agentId,
    );
    if (!participant) return;
    const { label, draft, caret } = completeActiveMention(participant);
    setRoomDraft(activeRoom.id, draft);
    setMentionDismissal({
      start: mentionQuery.start,
      query: `${label} `,
      completed: true,
    });
    placeComposerCaret(caret);
  }

  useEffect(() => {
    if (!mentionPaletteOpen || !mentionQuery) return;
    function onPointerDown(event: PointerEvent) {
      if (
        mentionQuery &&
        !composerWrapRef.current?.contains(event.target as Node)
      ) {
        setMentionDismissal({ ...mentionQuery, completed: false });
      }
    }
    document.addEventListener("pointerdown", onPointerDown);
    return () => document.removeEventListener("pointerdown", onPointerDown);
  }, [mentionPaletteOpen, mentionQuery]);

  return {
    mentionQuery,
    mentionPaletteOpen,
    mentionEntries,
    mentionCapReached,
    selectableMentionIndexes,
    mentionActiveIndex,
    dismissMentionQuery,
    applyMentionEntry,
  };
}

export type MentionPalette = ReturnType<typeof useMentionPalette>;
