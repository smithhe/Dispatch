import type { ChatAutonomyMode, RuntimeKind } from "../../types";

export const CHAT_AUTONOMY_MODES: readonly {
  value: ChatAutonomyMode;
  label: string;
  shortLabel: string;
  rank: number;
  description: string;
}[] = [
  {
    value: "plan_read_only",
    label: "Plan / Read-Only",
    shortLabel: "Read-Only",
    rank: 0,
    description:
      "Inspect code and discuss plans without modifying files or running mutating tools.",
  },
  {
    value: "approval_required",
    label: "Approval-Required",
    shortLabel: "Approval-Required",
    rank: 1,
    description:
      "Allow safe read-only inspection; pause for approval before edits, mutating commands, or repository actions.",
  },
  {
    value: "auto_edit",
    label: "Auto-Edit",
    shortLabel: "Auto-Edit",
    rank: 2,
    description:
      "Auto-approve edits and commands confined to the workspace; prompt for outside-workspace or privileged actions.",
  },
  {
    value: "auto_approve",
    label: "Auto-Approve",
    shortLabel: "Auto-Approve",
    rank: 3,
    description:
      "Run workspace-scoped edits and commands automatically without prompts (Codex only).",
  },
  {
    value: "full_access",
    label: "Full Access",
    shortLabel: "Full Access",
    rank: 4,
    description:
      "Allow all edits and tool executions automatically without approval prompts up to Product safety policy ceilings.",
  },
];

export function supportsAutoApproveForRuntime(
  runtime: RuntimeKind | undefined,
): boolean {
  return runtime === "codex";
}

export function getSupportedAutonomyModes(
  runtime: RuntimeKind | undefined,
): typeof CHAT_AUTONOMY_MODES {
  if (runtime === undefined || supportsAutoApproveForRuntime(runtime)) {
    return CHAT_AUTONOMY_MODES;
  }
  return CHAT_AUTONOMY_MODES.filter((opt) => opt.value !== "auto_approve");
}

export function formatAutonomyModeLabel(
  mode: ChatAutonomyMode | undefined,
): string {
  switch (mode) {
    case "plan_read_only":
      return "Plan / Read-Only";
    case "approval_required":
      return "Approval-Required";
    case "auto_edit":
      return "Auto-Edit";
    case "auto_approve":
      return "Auto-Approve";
    case "full_access":
      return "Full Access";
    default:
      return "Approval-Required";
  }
}

export function autonomyModeRank(mode: ChatAutonomyMode | undefined): number {
  switch (mode) {
    case "plan_read_only":
      return 0;
    case "auto_edit":
      return 2;
    case "auto_approve":
      return 3;
    case "full_access":
      return 4;
    case "approval_required":
    default:
      return 1;
  }
}

/**
 * Returns the monotonic step-down options allowed for a chat session override given
 * the target agent's hired `chat_autonomy_mode` and harness runtime (a session can narrow
 * or match, never escalate, and never select harness-unsupported modes).
 */
export function allowedAutonomyStepDownOptions(
  agentMode: ChatAutonomyMode | undefined,
  runtime?: RuntimeKind,
): typeof CHAT_AUTONOMY_MODES {
  const maxRank = autonomyModeRank(agentMode);
  return getSupportedAutonomyModes(runtime).filter(
    (opt) => opt.rank <= maxRank,
  );
}
