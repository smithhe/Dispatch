import type { components } from "./api/generated/schema";

export type TicketStage = components["schemas"]["TicketStage"];
export type TicketKind = components["schemas"]["TicketKind"];
export type BlockerState = components["schemas"]["BlockerState"];
export type BlockerInput = components["schemas"]["BlockerInput"];
export type RuntimeKind = components["schemas"]["RuntimeKind"];
export type ObjectStoreBackend = components["schemas"]["ObjectStoreBackend"];
export type ExecutionGuardrails = components["schemas"]["ExecutionGuardrails"];
export type GoalGuardrails = components["schemas"]["GoalGuardrails"];
export type GoalUsage = components["schemas"]["GoalUsage"];
export type GoalGuardrailStatus = components["schemas"]["GoalGuardrailStatus"];
export type ExecutionOutcome = components["schemas"]["ExecutionOutcome"];
export type StopScope = components["schemas"]["StopScope"];
export type ApiMetaResponse = components["schemas"]["MetaResponse"];

export type BoardLayoutMode = components["schemas"]["BoardLayoutMode"];
export type SavedViewFilters = components["schemas"]["SavedViewFilters"];
export type SavedViewItem = components["schemas"]["SavedViewItem"];
export type SavedViewListResponse = components["schemas"]["SavedViewListResponse"];
export type CreateSavedViewRequest = components["schemas"]["CreateSavedViewRequest"];

export type DashboardResponse = components["schemas"]["DashboardResponse"];
export type DashboardAttentionSummary = components["schemas"]["DashboardAttentionSummary"];
export type AttentionItem = components["schemas"]["AttentionItem"];
export type AgentPulseSummary = components["schemas"]["AgentPulseSummary"];
export type RuntimePulseSummary = components["schemas"]["RuntimePulseSummary"];
export type ActiveExecutionSummary = components["schemas"]["ActiveExecutionSummary"];
export type DashboardGoalSummary = components["schemas"]["DashboardGoalSummary"];
export type OwnerProjectSummary = components["schemas"]["OwnerProjectSummary"];
export type OwnerAgentSummary = components["schemas"]["OwnerAgentSummary"];
export type StageCount = components["schemas"]["StageCount"];

export type OwnerTicketSummary = components["schemas"]["OwnerTicketSummary"];
export type TicketListResponse = components["schemas"]["TicketListResponse"];
export type OwnerTicketDetailResponse = components["schemas"]["OwnerTicketDetailResponse"];
export type CreateTicketRequest = components["schemas"]["CreateTicketRequest"];
export type UpdateTicketRequest = components["schemas"]["UpdateTicketRequest"];
export type TransitionTicketStageRequest =
  components["schemas"]["TransitionTicketStageRequest"];
export type StopTicketRequest = components["schemas"]["StopTicketRequest"];
export type StopTicketResponse = components["schemas"]["StopTicketResponse"];
export type WorkspaceSearchResponse =
  components["schemas"]["WorkspaceSearchResponse"];
export type OwnerMeResponse = components["schemas"]["OwnerMeResponse"];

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

export interface BoardFilterState {
  projectId: string;
  goalId: string;
  stage: TicketStage | "";
  agentId: string;
  kind: TicketKind | "";
  blockedOnly: boolean;
  q: string;
}

export const EMPTY_BOARD_FILTERS: BoardFilterState = {
  projectId: "",
  goalId: "",
  stage: "",
  agentId: "",
  kind: "",
  blockedOnly: false,
  q: "",
};
