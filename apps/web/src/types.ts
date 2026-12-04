export type TicketStage =
  | "backlog"
  | "ready"
  | "in_progress"
  | "blocked"
  | "in_review"
  | "done";

export type RuntimeKind = "codex" | "hermes" | "cursor_cloud" | "antigravity";

export interface ExecutionGuardrails {
  stall_timeout_secs: number;
  soft_checkpoint_secs: number;
  hard_ceiling_secs: number;
}

export interface GoalGuardrails {
  max_active_secs: number;
  max_attempts: number;
  max_review_rounds: number;
}

export interface ServerMeta {
  service: string;
  version: string;
  stages: TicketStage[];
  runtimes: RuntimeKind[];
  oidc_configured: boolean;
  object_store_backend: "memory" | "local" | "s3";
  log_retention_days: number;
  execution_guardrails: ExecutionGuardrails;
  goal_guardrails: GoalGuardrails;
}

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
