import type { components } from "./api/generated/schema";

export type TicketStage = components["schemas"]["TicketStage"];
export type RuntimeKind = components["schemas"]["RuntimeKind"];
export type ObjectStoreBackend = components["schemas"]["ObjectStoreBackend"];
export type ExecutionGuardrails = components["schemas"]["ExecutionGuardrails"];
export type GoalGuardrails = components["schemas"]["GoalGuardrails"];
export type ApiMetaResponse = components["schemas"]["MetaResponse"];

/**
 * Forward-compatible string union preserving autocomplete for known OpenAPI enum
 * variants while allowing additive values from newer servers without breaking older clients.
 */
export type ExtensibleEnum<T extends string> = T | (string & {});

export type ServerMeta = Omit<
  ApiMetaResponse,
  "stages" | "runtimes" | "object_store_backend"
> & {
  stages: ExtensibleEnum<TicketStage>[];
  runtimes: ExtensibleEnum<RuntimeKind>[];
  object_store_backend: ExtensibleEnum<ObjectStoreBackend>;
};

export type NavSection =
  | "dashboard"
  | "board"
  | "inbox"
  | "agents"
  | "goals"
  | "projects"
  | "settings";

export interface BoardColumnSpec {
  id: TicketStage;
  label: string;
  highlighted?: boolean;
  emptyHint: string;
}

export const BOARD_COLUMNS: readonly BoardColumnSpec[] = [
  {
    id: "backlog",
    label: "Backlog",
    emptyHint: "Drafts and unscheduled items stay inactive.",
  },
  {
    id: "ready",
    label: "Ready",
    emptyHint: "Explicit assignment or delegation starts work.",
  },
  {
    id: "in_progress",
    label: "In Progress",
    emptyHint: "Active agent runs appear here with live status.",
  },
  {
    id: "blocked",
    label: "Blocked",
    highlighted: true,
    emptyHint: "Dedicated synced column with prior-stage memory.",
  },
  {
    id: "in_review",
    label: "In Review",
    emptyHint: "Open PRs awaiting checks and review verdicts.",
  },
  {
    id: "done",
    label: "Done",
    emptyHint: "Requires merged PR and agreed verification.",
  },
];
