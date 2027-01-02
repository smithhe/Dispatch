import type { SlashPaletteEntry } from "../../components/ChatComposer";
import { CONTINUE_TURN_INCREMENT } from "./roomPresentation";

export const COMMS_BUILTIN_SLASH_COMMANDS: readonly SlashPaletteEntry[] = [
  {
    kind: "command",
    name: "pause",
    description: "Pause automated agent turns in this room",
    badge: "Room",
  },
  {
    kind: "command",
    name: "continue",
    description: `Resume room or extend turn budget (+${CONTINUE_TURN_INCREMENT} turns)`,
    badge: "Room",
  },
  {
    kind: "command",
    name: "close",
    description: "Close this room and archive its transcript",
    badge: "Room",
  },
  {
    kind: "command",
    name: "help",
    description: "Show available room slash commands",
    badge: "Command",
  },
  {
    kind: "command",
    name: "skills",
    description: "Browse available skills and slash commands",
    badge: "Command",
  },
];

export const COMMS_BUILTIN_SLASH_COMMAND_NAMES: ReadonlySet<string> = new Set(
  COMMS_BUILTIN_SLASH_COMMANDS.map((entry) => entry.name),
);

export const COMMS_HELP_HINT_TEXT =
  `Room slash commands: /pause (pause turns), /continue (resume or extend +${CONTINUE_TURN_INCREMENT} turns), /close (close room), /skills (browse skills), /help (show this hint).`;
