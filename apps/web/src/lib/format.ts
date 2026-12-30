import type {
  ActionType,
  ProductStatus,
  RuntimeKind,
  TargetEnvironment,
  TicketStage,
} from "../types";

export const RUNTIME_LABELS: Record<RuntimeKind, string> = {
  codex: "Codex",
  cursor_cloud: "CursorCloud",
  antigravity: "Antigravity",
};

export function formatRuntimeLabel(runtime: string): string {
  if (runtime in RUNTIME_LABELS) {
    return RUNTIME_LABELS[runtime as RuntimeKind];
  }
  return runtime;
}

export const STAGE_LABELS: Record<TicketStage, string> = {
  backlog: "Backlog",
  ready: "Ready",
  in_progress: "In Progress",
  blocked: "Blocked",
  in_review: "In Review",
  done: "Done",
};

/** An action identifier such as `run_tests` as plain words. */
export function formatActionName(action: string): string {
  return action.replace(/_/g, " ");
}

export function formatStageLabel(stage: TicketStage): string {
  return STAGE_LABELS[stage];
}

export function stagePillClass(stage: TicketStage): string {
  switch (stage) {
    case "in_progress":
      return "pill pill-running";
    case "blocked":
      return "pill pill-blocked";
    case "in_review":
      return "pill pill-review";
    case "done":
      return "pill pill-done";
    default:
      return "pill";
  }
}

export function formatProductLabel(productId: string): string {
  const cleaned = productId.replace(/^(?:prod|proj)[_-]/i, "").trim();
  if (!cleaned) return productId;
  return cleaned
    .split(/[_-]+/)
    .filter(Boolean)
    .map((word) => word.charAt(0).toUpperCase() + word.slice(1))
    .join(" ");
}

/**
 * Resolves a human-friendly Product display name, preferring the authoritative `productName`
 * returned by the server and falling back to `formatProductLabel(productId)` only when absent.
 */
export function resolveProductName(
  productId: string,
  productName?: string | null,
): string {
  const trimmed = productName?.trim();
  if (trimmed) return trimmed;
  return formatProductLabel(productId);
}

/**
 * Derives a valid lowercase hyphenated slug matching backend `Product` slug rules.
 */
export function slugifyProductName(raw: string): string {
  const normalized = raw
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-+|-+$/g, "")
    .slice(0, 128)
    .replace(/-+$/g, "");
  return normalized || "product";
}

export function formatProductStatusLabel(status: ProductStatus): string {
  switch (status) {
    case "active":
      return "Active";
    case "paused":
      return "Paused";
    case "archived":
      return "Archived";
  }
}

export function productStatusPillClass(status: ProductStatus): string {
  switch (status) {
    case "active":
      return "pill pill-done";
    case "paused":
      return "pill pill-blocked";
    case "archived":
      return "pill";
  }
}

export function formatOutcomeLabel(outcome: string): string {
  switch (outcome) {
    case "running":
      return "Running";
    case "cancelling":
      return "Stopping";
    case "unknown_hold":
      return "Hold";
    case "completed":
      return "Completed";
    case "failed":
      return "Failed";
    case "cancelled":
      return "Cancelled";
    default:
      return outcome;
  }
}

export function formatAgentInitials(name: string): string {
  const [first, second] = name.trim().split(/\s+/).filter(Boolean);
  if (!first) return "?";
  if (!second) return first.slice(0, 2).toUpperCase();
  return `${first.charAt(0)}${second.charAt(0)}`.toUpperCase();
}

/**
 * Resolves an external PM tracker URL for a synced Linear issue key (e.g. `ENG-142`)
 * or explicit `https://` issue URL. Returns `null` for internal local ticket IDs.
 */
export function buildTrackerIssueUrl(
  linearIssueId?: string | null,
): string | null {
  const trimmed = linearIssueId?.trim();
  if (!trimmed) return null;
  if (/^https:\/\//i.test(trimmed)) {
    return trimmed;
  }
  if (/^[A-Z][A-Z0-9]*-\d+$/.test(trimmed)) {
    return `https://linear.app/issue/${encodeURIComponent(trimmed)}`;
  }
  return null;
}

export function outcomePillClass(outcome: string): string {
  switch (outcome) {
    case "running":
      return "pill pill-running";
    case "cancelling":
      return "pill pill-blocked";
    case "unknown_hold":
      return "pill pill-stopped";
    case "completed":
      return "pill pill-done";
    case "failed":
    case "cancelled":
      return "pill pill-stopped";
    default:
      return "pill";
  }
}

export function formatRelativeTime(iso: string): string {
  const ts = Date.parse(iso);
  if (Number.isNaN(ts)) {
    return iso;
  }
  const diffSecs = Math.max(0, Math.floor((Date.now() - ts) / 1000));
  if (diffSecs < 60) return `${diffSecs}s ago`;
  const diffMins = Math.floor(diffSecs / 60);
  if (diffMins < 60) return `${diffMins}m ago`;
  const diffHours = Math.floor(diffMins / 60);
  if (diffHours < 24) return `${diffHours}h ago`;
  const diffDays = Math.floor(diffHours / 24);
  return `${diffDays}d ago`;
}

function joinList(items: readonly string[]): string {
  if (items.length === 0) return "";
  if (items.length === 1) return items[0]!;
  if (items.length === 2) return `${items[0]} and ${items[1]}`;
  return `${items.slice(0, -1).join(", ")}, and ${items[items.length - 1]}`;
}

/**
 * Produces a concise plain-English summary of what agents are permitted to do
 * under a Product or Project policy scope.
 */
export function summarizeAgentScope(opts: {
  repositories: readonly string[];
  environments: readonly TargetEnvironment[];
  actions: readonly ActionType[];
  autoMergeRepositories?: readonly string[];
}): string {
  const { repositories, environments, actions, autoMergeRepositories } = opts;

  if (repositories.length === 0 && actions.length === 0) {
    return "No repositories or actions enabled — agents cannot run work here yet.";
  }

  const capabilities: string[] = [];
  if (actions.includes("read_repo")) capabilities.push("read code");
  if (actions.includes("create_branch") || actions.includes("push_code")) {
    capabilities.push("push branches");
  }
  if (actions.includes("run_tests")) capabilities.push("run tests");
  if (actions.includes("open_pull_request")) capabilities.push("open PRs");
  if (actions.includes("comment_pull_request")) capabilities.push("comment on PRs");
  if (actions.includes("merge_pull_request")) capabilities.push("merge PRs");

  const deployTargets: string[] = [];
  if (actions.includes("deploy_staging")) {
    const stagingNames = environments
      .filter((e) => e.tier === "staging")
      .map((e) => e.name);
    deployTargets.push(
      stagingNames.length > 0 ? joinList(stagingNames) : "staging",
    );
  }
  if (actions.includes("deploy_production")) {
    const prodNames = environments
      .filter((e) => e.tier === "production")
      .map((e) => e.name);
    deployTargets.push(
      prodNames.length > 0 ? joinList(prodNames) : "production",
    );
  }
  if (deployTargets.length > 0) {
    capabilities.push(`deploy to ${joinList(deployTargets)}`);
  }
  if (actions.includes("modify_infrastructure")) {
    capabilities.push("modify infrastructure");
  }
  if (actions.includes("manage_tickets")) {
    capabilities.push("manage tickets");
  }

  const actionClause =
    capabilities.length > 0
      ? `Agents can ${joinList(capabilities)}`
      : "No agent actions enabled";

  const repoClause =
    repositories.length === 0
      ? " (no repositories attached)"
      : repositories.length === 1
        ? ` in ${repositories[0]}`
        : ` across ${repositories.length} repositories`;

  let autoMergeClause = "";
  if (autoMergeRepositories !== undefined && repositories.length > 0) {
    autoMergeClause =
      autoMergeRepositories.length === 0
        ? " · Auto-merge off"
        : autoMergeRepositories.length === repositories.length
          ? " · Auto-merge on"
          : ` · Auto-merge on ${autoMergeRepositories.length} of ${repositories.length} repos`;
  }

  return `${actionClause}${repoClause}${autoMergeClause}.`;
}
