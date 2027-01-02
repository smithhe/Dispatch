import { useEffect, useMemo } from "react";
import type { SlashPaletteEntry } from "../../components/ChatComposer";
import {
  COMMS_BUILTIN_SLASH_COMMAND_NAMES,
  COMMS_BUILTIN_SLASH_COMMANDS,
} from "./roomSlashCommands";
import type { useCommsAgents } from "./useCommsAgents";
import type { ComposerDraft } from "./useComposerDraft";
import type { RoomComposerState } from "./useRoomComposerState";

export function useSlashPalette({
  composer,
  draft,
  skillsQuery,
}: {
  composer: RoomComposerState;
  draft: ComposerDraft;
  skillsQuery: ReturnType<typeof useCommsAgents>["skillsQuery"];
}) {
  const { slashPaletteManualOpen, slashDismissedDraft, setSlashActiveIndex } =
    composer;
  const { activeDraft, caretIndex, composerDisabled } = draft;

  // Slash command & skills palette computation (strictly omits /compact and context management).
  const slashTriggerMatch = useMemo(() => {
    if (composerDisabled) return null;
    const afterCaret = activeDraft.slice(caretIndex);
    if (/^[a-zA-Z0-9_.:-]*\//.test(afterCaret)) return null;
    // Inside a word, as in `/cl|ient`, the slash belongs to a path rather than a query,
    // unless the Commands button asks for a replacement.
    if (!slashPaletteManualOpen && /^[a-zA-Z0-9_.:-]/.test(afterCaret)) {
      return null;
    }
    return /(?:^|\s)\/([a-zA-Z0-9_.:-]*)$/.exec(
      activeDraft.slice(0, caretIndex),
    );
  }, [activeDraft, caretIndex, composerDisabled, slashPaletteManualOpen]);

  const slashQuery = slashTriggerMatch ? (slashTriggerMatch[1] ?? "") : "";
  // Room commands act at once and clear the draft, so any other text rules them out.
  const roomCommandsAvailable = /^\s*(?:\/[a-zA-Z0-9_.:-]*\s*)?$/.test(
    activeDraft,
  );

  const slashCatalogEntries = useMemo<SlashPaletteEntry[]>(() => {
    const entries: SlashPaletteEntry[] = [...COMMS_BUILTIN_SLASH_COMMANDS];
    const seenNames = new Set(entries.map((entry) => entry.name.toLowerCase()));
    const catalog = skillsQuery.data;
    if (catalog) {
      for (const cmd of catalog.commands) {
        const lower = cmd.name.toLowerCase();
        if (lower === "compact" || seenNames.has(lower)) continue;
        seenNames.add(lower);
        entries.push({
          kind: "command",
          name: cmd.name,
          description: cmd.description,
          badge: "Command",
        });
      }
      for (const skill of catalog.skills) {
        const lower = skill.name.toLowerCase();
        if (lower === "compact" || seenNames.has(lower)) continue;
        seenNames.add(lower);
        entries.push({
          kind: "skill",
          name: skill.name,
          description: skill.description,
          badge: skill.source,
        });
      }
    }
    return entries;
  }, [skillsQuery.data]);

  const filteredSlashEntries = useMemo(() => {
    const q = slashQuery.trim().toLowerCase();
    const available = roomCommandsAvailable
      ? slashCatalogEntries
      : slashCatalogEntries.filter(
          (entry) => !COMMS_BUILTIN_SLASH_COMMAND_NAMES.has(entry.name),
        );
    if (!q) return available;
    return available.filter(
      (entry) =>
        entry.name.toLowerCase().includes(q) ||
        entry.description.toLowerCase().includes(q),
    );
  }, [roomCommandsAvailable, slashCatalogEntries, slashQuery]);

  // Within prose an unmatched slash is just text, not a failed search.
  const slashPaletteOpen =
    !composerDisabled &&
    (slashPaletteManualOpen ||
      (slashTriggerMatch !== null &&
        slashDismissedDraft !== activeDraft &&
        (roomCommandsAvailable || filteredSlashEntries.length > 0)));

  useEffect(() => {
    setSlashActiveIndex(0);
  }, [slashQuery, slashPaletteOpen]);

  return {
    slashTriggerMatch,
    slashQuery,
    roomCommandsAvailable,
    filteredSlashEntries,
    slashPaletteOpen,
  };
}

export type SlashPalette = ReturnType<typeof useSlashPalette>;

/** Closes the slash palette when the owner presses outside the composer. */
export function useSlashPaletteOutsidePress({
  composer,
  activeDraft,
  slashPaletteOpen,
}: {
  composer: RoomComposerState;
  activeDraft: string;
  slashPaletteOpen: boolean;
}) {
  const { composerWrapRef, setSlashPaletteManualOpen, setSlashDismissedDraft } =
    composer;

  useEffect(() => {
    if (!slashPaletteOpen) return;
    function onPointerDown(event: PointerEvent) {
      if (
        composerWrapRef.current &&
        !composerWrapRef.current.contains(event.target as Node)
      ) {
        setSlashPaletteManualOpen(false);
        setSlashDismissedDraft(activeDraft);
      }
    }
    document.addEventListener("pointerdown", onPointerDown);
    return () => document.removeEventListener("pointerdown", onPointerDown);
  }, [activeDraft, slashPaletteOpen]);
}
