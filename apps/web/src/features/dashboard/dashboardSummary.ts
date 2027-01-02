import {
  describeLiveActivityStatus,
  type LiveActivityTone,
} from "../../lib/liveActivity";
import type {
  DashboardAttentionSummary,
  DashboardResponse,
  LiveActivitySummary,
} from "../../types";

/** Stage totals for active work, without tickets done in completed projects. */
export function summarizePipeline(data: DashboardResponse) {
  const stageCountMap = new Map(
    data.stage_counts.map((sc) => [sc.stage, sc.count]),
  );
  const activeProjectDoneCount = data.active_projects.reduce(
    (sum, project) => sum + project.done_tickets,
    0,
  );
  const rawDoneCount = stageCountMap.get("done") ?? 0;
  const scopedDoneCount = Math.min(rawDoneCount, activeProjectDoneCount);
  const archivedDoneCount = Math.max(0, rawDoneCount - scopedDoneCount);
  const pipelineStageCounts = data.stage_counts.map((sc) =>
    sc.stage === "done" ? { ...sc, count: scopedDoneCount } : sc,
  );
  const pipelineTicketTotal = pipelineStageCounts.reduce(
    (sum, item) => sum + item.count,
    0,
  );
  const inProgressCount = stageCountMap.get("in_progress") ?? 0;
  const inReviewCount = stageCountMap.get("in_review") ?? 0;
  const inFlightCount = inProgressCount + inReviewCount;

  return {
    archivedDoneCount,
    pipelineStageCounts,
    pipelineTicketTotal,
    inProgressCount,
    inReviewCount,
    inFlightCount,
  };
}

export type NeedsYouTone = "danger" | "warning" | "clear";

/** What the attention counts add up to, given how many rows are left once overlaps are merged. */
export function summarizeAttention(
  attention: DashboardAttentionSummary,
  attentionCount: number,
) {
  const hasInboxItems =
    attention.pending_decisions +
      attention.pending_questions +
      attention.active_holds >
    0;

  const attentionBreakdown: string[] = [];
  if (attention.active_holds > 0) {
    attentionBreakdown.push(
      `${attention.active_holds} ${attention.active_holds === 1 ? "hold" : "holds"}`,
    );
  }
  if (attention.blocked_tickets > 0) {
    attentionBreakdown.push(`${attention.blocked_tickets} blocked`);
  }
  if (attention.pending_decisions > 0) {
    attentionBreakdown.push(
      `${attention.pending_decisions} ${attention.pending_decisions === 1 ? "decision" : "decisions"}`,
    );
  }
  const activeStops =
    attention.stopped_tickets + attention.stopped_projects;
  if (activeStops > 0) {
    attentionBreakdown.push(`${activeStops} stopped`);
  }

  const needsYouTone: NeedsYouTone =
    attention.active_holds + activeStops > 0
      ? "danger"
      : attentionCount > 0
        ? "warning"
        : "clear";

  return { hasInboxItems, attentionBreakdown, needsYouTone };
}

/** How many runs are in each state, and the line that says so. */
export function summarizeLiveRuns(activities: LiveActivitySummary[]) {
  const countActivities = (tone: LiveActivityTone) =>
    activities.filter((a) => describeLiveActivityStatus(a.status).tone === tone)
      .length;
  const runningCount = countActivities("running");
  const stoppingCount = countActivities("warning");
  const queuedCount = countActivities("queued");
  const holdRunCount = countActivities("danger");
  const activeRunCount = runningCount + stoppingCount;
  const runningSummaryText =
    [
      [runningCount, "running"] as const,
      [stoppingCount, "stopping"] as const,
      [queuedCount, "queued"] as const,
      [holdRunCount, "held"] as const,
    ]
      .filter(([count]) => count > 0)
      .map(([count, label]) => `${count} ${label}`)
      .join(" · ") || "All idle";

  return { holdRunCount, activeRunCount, runningSummaryText };
}
