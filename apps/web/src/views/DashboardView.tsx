import { useMemo } from "react";
import { useQuery } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import {
  formatProductStatusLabel,
  formatRelativeTime,
  formatRuntimeLabel,
  formatStageLabel,
  productStatusPillClass,
  resolveProductName,
} from "../lib/format";
import type {
  ActiveExecutionSummary,
  AttentionItem,
  TicketStage,
} from "../types";

const MAX_VISIBLE_ATTENTION = 5;

interface ConsolidatedAttention {
  id: string;
  primary: AttentionItem;
  title: string;
  summary: string;
  tagLabel: string;
  tone: "danger" | "warning" | "review" | "info";
  secondaryHint?: string;
  createdAt?: string | null;
  destination: "inbox" | "ticket" | "projects";
}

function isGenericInboxSummary(summary: string): boolean {
  const normalized = summary.trim().toLowerCase();
  return (
    normalized === "" ||
    normalized === "pending owner decision card in inbox." ||
    normalized === "pending owner decision card in inbox"
  );
}

function cleanBlockerSummary(summary: string): string {
  const dashIdx = summary.indexOf(" — Owner:");
  if (dashIdx > 0) {
    return summary.slice(0, dashIdx).trim();
  }
  return summary.trim();
}

function classifyAttention(item: AttentionItem): {
  tagLabel: string;
  tone: ConsolidatedAttention["tone"];
} {
  switch (item.kind) {
    case "execution_hold":
      return { tagLabel: "Hold", tone: "danger" };
    case "stop_control":
      return { tagLabel: "Stopped", tone: "danger" };
    case "blocked_ticket":
      return { tagLabel: "Blocked", tone: "warning" };
    case "pending_decision":
      return { tagLabel: "Decision", tone: "review" };
    case "pending_question":
      return { tagLabel: "Question", tone: "info" };
  }
}

/**
 * Consolidates overlapping attention rows that belong to the same underlying
 * decision card or ticket so the Dashboard shows each real issue once.
 */
function consolidateAttentionItems(
  items: readonly AttentionItem[],
): ConsolidatedAttention[] {
  const decisionByCardId = new Map<string, AttentionItem>();
  const decisionByTicketId = new Map<string, AttentionItem>();

  for (const item of items) {
    if (item.kind === "pending_decision") {
      if (item.decision_card_id) {
        decisionByCardId.set(item.decision_card_id, item);
      }
      if (item.ticket_id && !decisionByTicketId.has(item.ticket_id)) {
        decisionByTicketId.set(item.ticket_id, item);
      }
    }
  }

  const contextByCardId = new Map<
    string,
    {
      summary?: string;
      hasHold?: boolean;
      isBlocked?: boolean;
      createdAt?: string;
    }
  >();
  const absorbedIds = new Set<string>();

  for (const item of items) {
    if (item.kind === "pending_question" && item.decision_card_id) {
      const parent = decisionByCardId.get(item.decision_card_id);
      if (parent) {
        absorbedIds.add(item.id);
        const ctx = contextByCardId.get(parent.id) ?? {};
        if (!ctx.summary && item.title.trim()) {
          ctx.summary = item.title.trim();
        }
        if (!ctx.createdAt && item.created_at) {
          ctx.createdAt = item.created_at;
        }
        contextByCardId.set(parent.id, ctx);
      }
      continue;
    }

    if (
      (item.kind === "execution_hold" || item.kind === "blocked_ticket") &&
      item.ticket_id
    ) {
      const parent = decisionByTicketId.get(item.ticket_id);
      if (parent) {
        absorbedIds.add(item.id);
        const ctx = contextByCardId.get(parent.id) ?? {};
        if (item.kind === "execution_hold") {
          ctx.hasHold = true;
          if (item.summary.trim()) {
            ctx.summary = item.summary.trim();
          }
        } else {
          ctx.isBlocked = true;
          if (!ctx.summary && item.summary.trim()) {
            ctx.summary = cleanBlockerSummary(item.summary);
          }
        }
        if (!ctx.createdAt && item.created_at) {
          ctx.createdAt = item.created_at;
        }
        contextByCardId.set(parent.id, ctx);
      }
    }
  }

  const consolidated: ConsolidatedAttention[] = [];

  for (const item of items) {
    if (absorbedIds.has(item.id)) continue;

    const base = classifyAttention(item);
    const merged = contextByCardId.get(item.id);

    let tagLabel = base.tagLabel;
    let tone = base.tone;
    let secondaryHint: string | undefined;
    let summary =
      item.kind === "blocked_ticket"
        ? cleanBlockerSummary(item.summary)
        : item.summary.trim();
    let createdAt = item.created_at ?? null;

    if (merged) {
      if (merged.hasHold) {
        tagLabel = "Hold";
        tone = "danger";
      }
      if (merged.isBlocked) {
        secondaryHint = "Blocks ticket";
      }
      if (merged.summary && isGenericInboxSummary(summary)) {
        summary = merged.summary;
      }
      if (!createdAt && merged.createdAt) {
        createdAt = merged.createdAt;
      }
    }

    const destination: ConsolidatedAttention["destination"] =
      item.kind === "pending_decision" ||
      item.kind === "pending_question" ||
      item.decision_card_id
        ? "inbox"
        : item.ticket_id
          ? "ticket"
          : item.project_id
            ? "projects"
            : "inbox";

    consolidated.push({
      id: item.id,
      primary: item,
      title: item.title,
      summary: summary || "Action required",
      tagLabel,
      tone,
      secondaryHint,
      createdAt,
      destination,
    });
  }

  const tonePriority: Record<ConsolidatedAttention["tone"], number> = {
    danger: 0,
    warning: 1,
    review: 2,
    info: 3,
  };
  consolidated.sort((a, b) => tonePriority[a.tone] - tonePriority[b.tone]);

  return consolidated;
}

function formatElapsedShort(iso: string): string {
  const ts = Date.parse(iso);
  if (Number.isNaN(ts)) {
    return "";
  }
  const diffSecs = Math.max(0, Math.floor((Date.now() - ts) / 1000));
  if (diffSecs < 60) return "<1m";
  const diffMins = Math.floor(diffSecs / 60);
  if (diffMins < 60) return `${diffMins}m`;
  const hours = Math.floor(diffMins / 60);
  const mins = diffMins % 60;
  if (hours < 24) {
    return mins > 0 ? `${hours}h ${mins}m` : `${hours}h`;
  }
  const days = Math.floor(hours / 24);
  return `${days}d`;
}

function agentInitials(name: string): string {
  const [first, second] = name.trim().split(/\s+/).filter(Boolean);
  if (!first) return "?";
  if (!second) return first.slice(0, 2).toUpperCase();
  return `${first.charAt(0)}${second.charAt(0)}`.toUpperCase();
}

function classifyExecution(exec: ActiveExecutionSummary): {
  label: string;
  tone: "running" | "danger" | "warning";
} {
  if (exec.outcome === "unknown_hold") {
    return { label: "Hold", tone: "danger" };
  }
  if (exec.stop_requested || exec.outcome === "cancelling") {
    return { label: "Stopping", tone: "warning" };
  }
  return { label: "Running", tone: "running" };
}

function stageSegmentClass(stage: TicketStage): string {
  switch (stage) {
    case "backlog":
      return "stage-seg-backlog";
    case "ready":
      return "stage-seg-ready";
    case "in_progress":
      return "stage-seg-progress";
    case "blocked":
      return "stage-seg-blocked";
    case "in_review":
      return "stage-seg-review";
    case "done":
      return "stage-seg-done";
  }
}

export function DashboardView() {
  const api = useWorkspaceApi();
  const navigate = useNavigate();

  const dashboardQuery = useQuery({
    queryKey: ["dashboard"],
    queryFn: ({ signal }) => api.getDashboard(undefined, signal),
    staleTime: 15_000,
    refetchInterval: 20_000,
    refetchIntervalInBackground: false,
    retry: false,
  });

  const consolidatedAttention = useMemo(
    () =>
      dashboardQuery.data
        ? consolidateAttentionItems(dashboardQuery.data.attention.items)
        : [],
    [dashboardQuery.data],
  );

  if (dashboardQuery.isLoading && !dashboardQuery.data) {
    return (
      <div className="dashboard-page">
        <section className="dash-surface dash-empty-state">
          <h1 className="dash-hero-title">Dashboard</h1>
          <p className="dash-muted">Loading workspace summary...</p>
        </section>
      </div>
    );
  }

  if (!dashboardQuery.data) {
    const isUnauth =
      dashboardQuery.error instanceof ApiError &&
      dashboardQuery.error.status === 401;
    return (
      <div className="dashboard-page">
        <header className="dash-hero">
          <div className="dash-hero-copy">
            <h1 className="dash-hero-title">Dashboard</h1>
            <p className="dash-muted">
              Workspace overview and items requiring your attention
            </p>
          </div>
        </header>
        <div className="offline-banner" role="status">
          <span>
            {isUnauth
              ? "Owner sign-in is required to load live workspace metrics from dispatch-server."
              : "dispatch-server is currently unreachable. Connect to :8080 for live workspace metrics."}
          </span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void dashboardQuery.refetch()}
          >
            Retry
          </button>
        </div>
      </div>
    );
  }

  const data = dashboardQuery.data;
  const visibleAttention = consolidatedAttention.slice(
    0,
    MAX_VISIBLE_ATTENTION,
  );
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

  const configuredRuntimes = data.agent_pulse.by_runtime.filter(
    (rt) => rt.total > 0,
  );
  const visibleRuntimes =
    configuredRuntimes.length > 0
      ? configuredRuntimes
      : data.agent_pulse.by_runtime;

  const holdRunCount = data.agent_pulse.active_executions.filter(
    (exec) => exec.outcome === "unknown_hold",
  ).length;
  const liveRunCount = data.agent_pulse.active_executions.length - holdRunCount;

  const runningSummaryParts: string[] = [];
  if (liveRunCount > 0) {
    runningSummaryParts.push(`${liveRunCount} running`);
  }
  if (holdRunCount > 0) {
    runningSummaryParts.push(
      `${holdRunCount} ${holdRunCount === 1 ? "hold" : "holds"}`,
    );
  }
  const runningSummaryText =
    runningSummaryParts.length > 0 ? runningSummaryParts.join(" · ") : "All idle";

  const hasInboxItems =
    data.attention.pending_decisions +
      data.attention.pending_questions +
      data.attention.active_holds >
    0;

  const attentionBreakdown: string[] = [];
  if (data.attention.active_holds > 0) {
    attentionBreakdown.push(
      `${data.attention.active_holds} ${data.attention.active_holds === 1 ? "hold" : "holds"}`,
    );
  }
  if (data.attention.blocked_tickets > 0) {
    attentionBreakdown.push(`${data.attention.blocked_tickets} blocked`);
  }
  if (data.attention.pending_decisions > 0) {
    attentionBreakdown.push(
      `${data.attention.pending_decisions} ${data.attention.pending_decisions === 1 ? "decision" : "decisions"}`,
    );
  }
  const activeStops =
    data.attention.stopped_tickets + data.attention.stopped_projects;
  if (activeStops > 0) {
    attentionBreakdown.push(`${activeStops} stopped`);
  }

  const extraAttentionCount = Math.max(
    0,
    consolidatedAttention.length - visibleAttention.length,
  );
  const serverTruncated =
    data.attention.items.length < data.attention.total_attention_count;

  const needsYouTone =
    data.attention.active_holds + activeStops > 0
      ? "danger"
      : consolidatedAttention.length > 0
        ? "warning"
        : "clear";

  function handleAttentionClick(entry: ConsolidatedAttention) {
    if (entry.destination === "inbox") {
      void navigate({ to: "/inbox" });
    } else if (entry.destination === "ticket" && entry.primary.ticket_id) {
      void navigate({
        to: "/board",
        search: { ticket: entry.primary.ticket_id },
      });
    } else if (entry.destination === "projects") {
      void navigate({ to: "/projects" });
    } else {
      void navigate({ to: "/inbox" });
    }
  }

  return (
    <div className="dashboard-page">
      {/* Calm Entrance Header */}
      <header className="dash-hero">
        <div className="dash-hero-copy">
          <span className="dash-eyebrow">Overview</span>
          <h1 className="dash-hero-title">
            <span
              className={`dash-status-dot ${
                consolidatedAttention.length > 0 ? "attention" : "clear"
              }`}
              aria-hidden="true"
            />
            {consolidatedAttention.length > 0
              ? `${consolidatedAttention.length} ${
                  consolidatedAttention.length === 1
                    ? "item needs"
                    : "items need"
                } your attention`
              : "All clear"}
          </h1>
        </div>

        <div className="dash-hero-actions">
          <button
            type="button"
            className={`dash-action-icon${dashboardQuery.isFetching ? " is-spinning" : ""}`}
            aria-label="Refresh"
            title="Refresh dashboard"
            onClick={() => void dashboardQuery.refetch()}
          >
            <svg
              width="14"
              height="14"
              viewBox="0 0 16 16"
              fill="none"
              aria-hidden="true"
            >
              <path
                d="M13.5 8a5.5 5.5 0 1 1-1.35-3.6M13.5 2.75v2.75h-2.75"
                stroke="currentColor"
                strokeWidth="1.45"
                strokeLinecap="round"
                strokeLinejoin="round"
              />
            </svg>
          </button>
          <button
            type="button"
            className="dash-action-btn dash-action-primary"
            onClick={() => void navigate({ to: "/board" })}
          >
            <svg
              width="14"
              height="14"
              viewBox="0 0 16 16"
              fill="none"
              aria-hidden="true"
            >
              <rect
                x="2"
                y="2.5"
                width="3.2"
                height="11"
                rx="0.9"
                stroke="currentColor"
                strokeWidth="1.35"
              />
              <rect
                x="6.4"
                y="2.5"
                width="3.2"
                height="7.5"
                rx="0.9"
                stroke="currentColor"
                strokeWidth="1.35"
              />
              <rect
                x="10.8"
                y="2.5"
                width="3.2"
                height="9.5"
                rx="0.9"
                stroke="currentColor"
                strokeWidth="1.35"
              />
            </svg>
            <span>Open Board</span>
          </button>
          {hasInboxItems ? (
            <button
              type="button"
              className="dash-action-btn dash-action-primary"
              onClick={() => void navigate({ to: "/inbox" })}
            >
              <svg
                width="14"
                height="14"
                viewBox="0 0 16 16"
                fill="none"
                aria-hidden="true"
              >
                <path
                  d="M2.25 9.25V4a1.25 1.25 0 0 1 1.25-1.25h9A1.25 1.25 0 0 1 13.75 4v5.25m-11.5 0V12a1.25 1.25 0 0 0 1.25 1.25h9A1.25 1.25 0 0 0 13.75 12V9.25m-11.5 0h3.3l1 1.75h2.9l1-1.75h3.3"
                  stroke="currentColor"
                  strokeWidth="1.35"
                  strokeLinecap="round"
                  strokeLinejoin="round"
                />
              </svg>
              <span>Review Inbox</span>
              {consolidatedAttention.length > 0 ? (
                <span className="dash-action-count">
                  {consolidatedAttention.length}
                </span>
              ) : null}
            </button>
          ) : null}
        </div>
      </header>

      {/* Non-blocking background refresh error banner */}
      {dashboardQuery.isError ? (
        <div className="offline-banner" role="status">
          <span>
            {dashboardQuery.error instanceof ApiError &&
            dashboardQuery.error.status === 401
              ? "Owner session expired — sign in to resume live dashboard updates."
              : "Background refresh failed — showing last loaded workspace metrics."}
          </span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void dashboardQuery.refetch()}
          >
            Retry
          </button>
        </div>
      ) : null}

      {/* 3-Tile Full-Width Overview Strip */}
      <section className="dash-overview-strip" aria-label="Workspace overview">
        <button
          type="button"
          className={`dash-stat-tile tone-${needsYouTone}`}
          onClick={() => void navigate({ to: "/inbox" })}
        >
          <div className="dash-stat-top">
            <span className="dash-stat-label">Needs Attention</span>
            <span className={`dash-stat-dot tone-${needsYouTone}`} aria-hidden="true" />
          </div>
          <div className="dash-stat-value">{consolidatedAttention.length}</div>
          <div className="dash-stat-sub">
            {attentionBreakdown.length > 0
              ? attentionBreakdown.join(" · ")
              : "Nothing waiting on you"}
          </div>
        </button>

        <button
          type="button"
          className="dash-stat-tile"
          onClick={() =>
            void navigate({ to: "/board", search: { stage: "in_progress" } })
          }
        >
          <div className="dash-stat-top">
            <span className="dash-stat-label">In Flight</span>
            <span className="dash-stat-dot tone-info" aria-hidden="true" />
          </div>
          <div className="dash-stat-value">{inFlightCount}</div>
          <div className="dash-stat-sub">
            {inProgressCount} in progress · {inReviewCount} in review
          </div>
        </button>

        <button
          type="button"
          className="dash-stat-tile"
          onClick={() => void navigate({ to: "/agents" })}
        >
          <div className="dash-stat-top">
            <span className="dash-stat-label">Active Agents</span>
            <span
              className={`dash-stat-dot ${data.agent_pulse.busy > 0 ? "tone-info" : "tone-clear"}`}
              aria-hidden="true"
            />
          </div>
          <div className="dash-stat-value">{data.agent_pulse.busy}</div>
          <div className="dash-stat-sub">
            {data.agent_pulse.online} of {data.agent_pulse.total_agents} online
            {data.agent_pulse.idle > 0 ? ` · ${data.agent_pulse.idle} idle` : ""}
          </div>
        </button>
      </section>

      {/* Main Full-Width 60/40 Split */}
      <div className="dash-main-grid">
        {/* Left Column: Needs Attention + Workflow Pipeline */}
        <div className="dash-col">
          <section className="dash-surface" aria-label="Attention Required">
            <div className="dash-surface-head">
              <div className="dash-surface-title-group">
                <h2 className="dash-surface-title">Needs Attention</h2>
                {attentionBreakdown.length > 0 ? (
                  <span className="dash-inline-meta">
                    {attentionBreakdown.join(" · ")}
                  </span>
                ) : null}
              </div>
              {consolidatedAttention.length > 0 ? (
                <button
                  type="button"
                  className="dash-text-link"
                  onClick={() => void navigate({ to: "/inbox" })}
                >
                  Open Inbox →
                </button>
              ) : null}
            </div>

            {visibleAttention.length === 0 ? (
              <div className="dash-all-clear">
                Nothing is blocked, on hold, or waiting on a decision right now.
              </div>
            ) : (
              <div className="dash-list" role="list">
                {visibleAttention.map((entry) => (
                  <button
                    key={entry.id}
                    type="button"
                    role="listitem"
                    className="dash-attention-row"
                    onClick={() => handleAttentionClick(entry)}
                  >
                    <span
                      className={`dash-row-dot tone-${entry.tone}`}
                      aria-hidden="true"
                    />
                    <div className="dash-attention-copy">
                      <div className="dash-attention-title">{entry.title}</div>
                      <div className="dash-attention-summary">
                        {entry.primary.product_id ? (
                          <span>
                            {resolveProductName(
                              entry.primary.product_id,
                              entry.primary.product_name,
                            )}{" "}
                            ·{" "}
                          </span>
                        ) : null}
                        {entry.summary}
                      </div>
                    </div>
                    <div className="dash-attention-meta">
                      {entry.secondaryHint ? (
                        <span className="dash-subtle-hint">
                          {entry.secondaryHint}
                        </span>
                      ) : null}
                      {entry.createdAt ? (
                        <span className="dash-time-meta">
                          {formatRelativeTime(entry.createdAt)}
                        </span>
                      ) : null}
                      <span className={`dash-tag tone-${entry.tone}`}>
                        {entry.tagLabel}
                      </span>
                      <span className="dash-chevron" aria-hidden="true">
                        ›
                      </span>
                    </div>
                  </button>
                ))}
              </div>
            )}

            {extraAttentionCount > 0 || serverTruncated ? (
              <div className="dash-surface-foot">
                <span className="dash-muted">
                  {serverTruncated
                    ? `Showing ${data.attention.items.length} of ${data.attention.total_attention_count} attention items.`
                    : `+${extraAttentionCount} more in Inbox`}
                </span>
                <button
                  type="button"
                  className="dash-text-link"
                  onClick={() => void navigate({ to: "/inbox" })}
                >
                  View all →
                </button>
              </div>
            ) : null}
          </section>

          {/* Workflow Pipeline Summary */}
          <section
            className="dash-surface"
            aria-label="Organization stage counts"
          >
            <div className="dash-surface-head">
              <div className="dash-surface-title-group">
                <h2 className="dash-surface-title">Workflow Pipeline</h2>
                <span className="dash-inline-meta">
                  {pipelineTicketTotal}{" "}
                  {pipelineTicketTotal === 1 ? "ticket" : "tickets"} · active
                  work
                </span>
              </div>
              <button
                type="button"
                className="dash-text-link"
                onClick={() => void navigate({ to: "/board" })}
              >
                Open Board →
              </button>
            </div>

            <div className="dash-stage-meter">
              <div className="dash-stage-bar" role="presentation">
                {pipelineStageCounts.map((sc) =>
                  sc.count > 0 && pipelineTicketTotal > 0 ? (
                    <div
                      key={sc.stage}
                      className={`dash-stage-seg ${stageSegmentClass(sc.stage)}`}
                      style={{
                        width: `${(sc.count / pipelineTicketTotal) * 100}%`,
                      }}
                      title={`${formatStageLabel(sc.stage)}: ${sc.count}`}
                    />
                  ) : null,
                )}
              </div>
              <div className="dash-stage-legend-grid">
                {pipelineStageCounts.map((sc) => (
                  <button
                    key={sc.stage}
                    type="button"
                    className={`dash-stage-chip${
                      sc.stage === "blocked" && sc.count > 0
                        ? " is-blocked"
                        : ""
                    }${sc.count === 0 ? " is-empty" : ""}`}
                    title={
                      sc.stage === "done" && archivedDoneCount > 0
                        ? `${sc.count} done in active work (${archivedDoneCount} from completed projects excluded)`
                        : undefined
                    }
                    onClick={() =>
                      void navigate({
                        to: "/board",
                        search: { stage: sc.stage },
                      })
                    }
                  >
                    <span
                      className={`dash-stage-dot ${stageSegmentClass(sc.stage)}`}
                      aria-hidden="true"
                    />
                    <span className="dash-stage-label">
                      {formatStageLabel(sc.stage)}
                    </span>
                    <span className="dash-stage-count">{sc.count}</span>
                  </button>
                ))}
              </div>
            </div>
          </section>

          {data.products.length > 0 ? (
            <section className="dash-surface" aria-label="Workspace products">
              <div className="dash-surface-head">
                <div className="dash-surface-title-group">
                  <h2 className="dash-surface-title">Products</h2>
                  <span className="dash-inline-meta">
                    {data.products.length}{" "}
                    {data.products.length === 1 ? "product" : "products"}
                  </span>
                </div>
                <button
                  type="button"
                  className="dash-text-link"
                  onClick={() => void navigate({ to: "/products" })}
                >
                  All Products →
                </button>
              </div>
              <div className="dash-products-strip">
                {data.products.map((prod) => (
                  <button
                    key={prod.product_id}
                    type="button"
                    className="dash-product-tile"
                    onClick={() =>
                      void navigate({
                        to: "/board",
                        search: { productId: prod.product_id },
                      })
                    }
                  >
                    <div className="dash-product-tile-head">
                      <span className="dash-product-tile-name">
                        {resolveProductName(prod.product_id, prod.name)}
                      </span>
                      <span className={productStatusPillClass(prod.status)}>
                        {formatProductStatusLabel(prod.status)}
                      </span>
                    </div>
                    <span className="dash-product-tile-meta">
                      {prod.project_count}{" "}
                      {prod.project_count === 1 ? "project" : "projects"} ·{" "}
                      {prod.ticket_count}{" "}
                      {prod.ticket_count === 1 ? "ticket" : "tickets"}
                    </span>
                  </button>
                ))}
              </div>
            </section>
          ) : null}
        </div>

        {/* Right Column: Running Now */}
        <div className="dash-col">
          <section
            className="dash-surface dash-running-surface"
            aria-label="Agent Pulse"
          >
            <div className="dash-surface-head">
              <div className="dash-surface-title-group">
                <h2 className="dash-surface-title">Running Now</h2>
                <span
                  className={`dash-live-pill${
                    holdRunCount > 0
                      ? " tone-danger"
                      : liveRunCount > 0
                        ? " tone-running"
                        : ""
                  }`}
                >
                  {liveRunCount > 0 ? (
                    <span className="dash-live-pill-dot" aria-hidden="true" />
                  ) : null}
                  {runningSummaryText}
                </span>
              </div>
              <button
                type="button"
                className="dash-text-link"
                onClick={() => void navigate({ to: "/agents" })}
              >
                Agents &amp; Teams →
              </button>
            </div>

            <div className="dash-run-body">
              {data.agent_pulse.active_executions.length === 0 ? (
                <div className="dash-run-empty">
                  <span className="dash-run-empty-icon" aria-hidden="true">
                    <svg
                      width="16"
                      height="16"
                      viewBox="0 0 16 16"
                      fill="none"
                    >
                      <circle
                        cx="8"
                        cy="8"
                        r="5.5"
                        stroke="currentColor"
                        strokeWidth="1.4"
                      />
                      <path
                        d="M5.75 8.25 7.25 9.75 10.5 6.5"
                        stroke="currentColor"
                        strokeWidth="1.4"
                        strokeLinecap="round"
                        strokeLinejoin="round"
                      />
                    </svg>
                  </span>
                  <div>
                    <div className="dash-run-empty-title">
                      All agents are idle
                    </div>
                    <div className="dash-run-empty-sub">
                      {data.agent_pulse.online} of{" "}
                      {data.agent_pulse.total_agents} online and ready to pick
                      up queued work.
                    </div>
                  </div>
                </div>
              ) : (
                <div className="dash-run-list" role="list">
                  {data.agent_pulse.active_executions.map((exec) => {
                    const status = classifyExecution(exec);
                    const elapsed = formatElapsedShort(exec.started_at);
                    return (
                      <button
                        key={exec.execution_id}
                        type="button"
                        role="listitem"
                        className={`dash-run-card tone-${status.tone}`}
                        onClick={() =>
                          void navigate({
                            to: "/board",
                            search: { ticket: exec.ticket_id },
                          })
                        }
                      >
                        <div className="dash-run-card-top">
                          <div className="dash-run-title-wrap">
                            <span
                              className={`dash-run-beacon tone-${status.tone}`}
                              aria-hidden="true"
                            />
                            <span className="dash-run-title">
                              {exec.ticket_title}
                            </span>
                          </div>
                          <div className="dash-run-status-wrap">
                            {status.tone === "running" ? (
                              <span
                                className="dash-run-elapsed"
                                title={`Started ${formatRelativeTime(exec.started_at)}`}
                              >
                                {elapsed || formatRelativeTime(exec.started_at)}
                              </span>
                            ) : (
                              <span
                                className={`dash-tag tone-${status.tone}`}
                                title={`Started ${formatRelativeTime(exec.started_at)}`}
                              >
                                {status.label}
                                {elapsed ? ` · ${elapsed}` : ""}
                              </span>
                            )}
                            <span className="dash-chevron" aria-hidden="true">
                              ›
                            </span>
                          </div>
                        </div>

                        {exec.hold_reason ? (
                          <div className="dash-run-hold-reason">
                            <svg
                              width="12"
                              height="12"
                              viewBox="0 0 16 16"
                              fill="none"
                              aria-hidden="true"
                            >
                              <path
                                d="M8 2.25 14 13H2L8 2.25Z"
                                stroke="currentColor"
                                strokeWidth="1.4"
                                strokeLinejoin="round"
                              />
                              <path
                                d="M8 6.25v3M8 11.25h.01"
                                stroke="currentColor"
                                strokeWidth="1.4"
                                strokeLinecap="round"
                              />
                            </svg>
                            <span>{exec.hold_reason}</span>
                          </div>
                        ) : null}

                        <div className="dash-run-card-foot">
                          <span className="dash-run-agent">
                            <span
                              className="dash-agent-monogram"
                              aria-hidden="true"
                            >
                              {agentInitials(exec.agent_name)}
                            </span>
                            <span className="dash-run-agent-name">
                              {exec.agent_name}
                            </span>
                          </span>
                          <span className="dash-run-runtime-badge">
                            {formatRuntimeLabel(exec.runtime)}
                          </span>
                        </div>
                      </button>
                    );
                  })}
                </div>
              )}
            </div>

            <div className="dash-fleet-section">
              <div className="dash-fleet-head">
                <span className="dash-fleet-label">Fleet Capacity</span>
                <span className="dash-fleet-summary">
                  {data.agent_pulse.online}/{data.agent_pulse.total_agents}{" "}
                  online
                  {data.agent_pulse.idle > 0
                    ? ` · ${data.agent_pulse.idle} idle`
                    : ""}
                  {data.agent_pulse.offline > 0
                    ? ` · ${data.agent_pulse.offline} offline`
                    : ""}
                </span>
              </div>
              <div className="dash-runtime-grid">
                {visibleRuntimes.map((rt) => {
                  const busyPct =
                    rt.total > 0 ? Math.round((rt.busy / rt.total) * 100) : 0;
                  const onlinePct =
                    rt.total > 0 ? Math.round((rt.online / rt.total) * 100) : 0;
                  const stateNote =
                    rt.total === 0
                      ? "No agents"
                      : rt.busy > 0
                        ? `${rt.busy} busy${rt.idle > 0 ? ` · ${rt.idle} idle` : ""}`
                        : rt.online > 0
                          ? `${rt.online} idle`
                          : "Offline";
                  return (
                    <div key={rt.runtime} className="dash-runtime-card">
                      <div className="dash-runtime-card-top">
                        <span className="dash-runtime-card-name">
                          <span
                            className={`dash-runtime-dot${
                              rt.busy > 0
                                ? " busy"
                                : rt.online > 0
                                  ? " online"
                                  : ""
                            }`}
                            aria-hidden="true"
                          />
                          <span>{formatRuntimeLabel(rt.runtime)}</span>
                        </span>
                        <span className="dash-runtime-ratio">
                          {rt.online}/{rt.total}
                        </span>
                      </div>
                      <div
                        className="dash-runtime-bar"
                        role="presentation"
                        aria-hidden="true"
                      >
                        {onlinePct > 0 ? (
                          <span
                            className="dash-runtime-bar-online"
                            style={{ width: `${onlinePct}%` }}
                          />
                        ) : null}
                        {busyPct > 0 ? (
                          <span
                            className="dash-runtime-bar-busy"
                            style={{ width: `${busyPct}%` }}
                          />
                        ) : null}
                      </div>
                      <div className="dash-runtime-sub">{stateNote}</div>
                    </div>
                  );
                })}
              </div>
            </div>
          </section>

          {data.products.length > 0 ? (
            <section className="dash-surface" aria-label="Workspace products">
              <div className="dash-surface-head">
                <div className="dash-surface-title-group">
                  <h2 className="dash-surface-title">Products</h2>
                  <span className="dash-inline-meta">
                    {data.products.length}{" "}
                    {data.products.length === 1 ? "product" : "products"}
                  </span>
                </div>
                <button
                  type="button"
                  className="dash-text-link"
                  onClick={() => void navigate({ to: "/products" })}
                >
                  All Products →
                </button>
              </div>
              <div className="dash-products-strip">
                {data.products.map((prod) => (
                  <button
                    key={prod.product_id}
                    type="button"
                    className="dash-product-tile"
                    onClick={() =>
                      void navigate({
                        to: "/board",
                        search: { productId: prod.product_id },
                      })
                    }
                  >
                    <div className="dash-product-tile-head">
                      <span className="dash-product-tile-name">
                        {resolveProductName(prod.product_id, prod.name)}
                      </span>
                      <span className={productStatusPillClass(prod.status)}>
                        {formatProductStatusLabel(prod.status)}
                      </span>
                    </div>
                    <span className="dash-product-tile-meta">
                      {prod.project_count}{" "}
                      {prod.project_count === 1 ? "project" : "projects"} ·{" "}
                      {prod.ticket_count}{" "}
                      {prod.ticket_count === 1 ? "ticket" : "tickets"}
                    </span>
                  </button>
                ))}
              </div>
            </section>
          ) : null}
        </div>
      </div>
    </div>
  );
}
