import { useMemo } from "react";
import { useQuery } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import {
  formatRelativeTime,
  formatRuntimeLabel,
  formatStageLabel,
} from "../lib/format";
import { formatElapsedOverLimit } from "../lib/meta";
import type {
  AttentionItem,
  DashboardGoalSummary,
  TicketStage,
} from "../types";

const MAX_VISIBLE_ATTENTION = 5;
const MAX_VISIBLE_GOALS = 4;

interface ConsolidatedAttention {
  id: string;
  primary: AttentionItem;
  title: string;
  summary: string;
  tagLabel: string;
  tone: "danger" | "warning" | "review" | "info";
  secondaryHint?: string;
  createdAt?: string | null;
  destination: "inbox" | "ticket" | "goals";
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
          : item.goal_id
            ? "goals"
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

function goalAlertBadge(
  goal: DashboardGoalSummary,
): { label: string; tone: "danger" | "warning" } | null {
  if (goal.stopped) {
    return { label: "Stopped", tone: "danger" };
  }
  if (goal.guardrail_status.status === "exceeded") {
    return { label: "Limit exceeded", tone: "danger" };
  }
  const ratios = [
    goal.guardrails.max_active_secs > 0
      ? goal.usage.active_secs / goal.guardrails.max_active_secs
      : 0,
    goal.guardrails.max_attempts > 0
      ? goal.usage.attempts / goal.guardrails.max_attempts
      : 0,
    goal.guardrails.max_review_rounds > 0
      ? goal.usage.review_rounds / goal.guardrails.max_review_rounds
      : 0,
  ];
  if (Math.max(...ratios) >= 0.75) {
    return { label: "Near limit", tone: "warning" };
  }
  if (goal.blocked_tickets > 0) {
    return {
      label: `${goal.blocked_tickets} blocked`,
      tone: "warning",
    };
  }
  return null;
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
  const totalTickets = data.stage_counts.reduce(
    (sum, item) => sum + item.count,
    0,
  );
  const inProgressCount = stageCountMap.get("in_progress") ?? 0;
  const inReviewCount = stageCountMap.get("in_review") ?? 0;
  const inFlightCount = inProgressCount + inReviewCount;
  const doneGoalTickets = data.active_goals.reduce(
    (sum, g) => sum + g.done_tickets,
    0,
  );
  const totalGoalTickets = data.active_goals.reduce(
    (sum, g) => sum + g.total_tickets,
    0,
  );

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
    data.attention.stopped_tickets + data.attention.stopped_goals;
  if (activeStops > 0) {
    attentionBreakdown.push(`${activeStops} stopped`);
  }

  const visibleGoals = data.active_goals.slice(0, MAX_VISIBLE_GOALS);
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
    } else if (entry.destination === "goals") {
      void navigate({ to: "/goals" });
    } else {
      void navigate({ to: "/inbox" });
    }
  }

  return (
    <div className="dashboard-page">
      {/* Calm Entrance Header */}
      <header className="dash-hero">
        <div className="dash-hero-copy">
          <span className="dash-eyebrow">{data.org_name}</span>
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
            className="btn-icon-ghost"
            aria-label="Refresh"
            title="Refresh"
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
                strokeWidth="1.5"
                strokeLinecap="round"
                strokeLinejoin="round"
              />
            </svg>
          </button>
          <button
            type="button"
            className="btn"
            onClick={() => void navigate({ to: "/board" })}
          >
            Open Board
          </button>
          {hasInboxItems ? (
            <button
              type="button"
              className="btn btn-primary"
              onClick={() => void navigate({ to: "/inbox" })}
            >
              Review Inbox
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

      {/* 4-Tile Full-Width Overview Strip */}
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

        <button
          type="button"
          className="dash-stat-tile"
          onClick={() => void navigate({ to: "/goals" })}
        >
          <div className="dash-stat-top">
            <span className="dash-stat-label">Active Goals</span>
            <span className="dash-stat-dot tone-muted" aria-hidden="true" />
          </div>
          <div className="dash-stat-value">{data.active_goals.length}</div>
          <div className="dash-stat-sub">
            {totalGoalTickets > 0
              ? `${doneGoalTickets}/${totalGoalTickets} tickets complete`
              : "No tickets tracked yet"}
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
                  {totalTickets} {totalTickets === 1 ? "ticket" : "tickets"}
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
                {data.stage_counts.map((sc) =>
                  sc.count > 0 && totalTickets > 0 ? (
                    <div
                      key={sc.stage}
                      className={`dash-stage-seg ${stageSegmentClass(sc.stage)}`}
                      style={{
                        width: `${(sc.count / totalTickets) * 100}%`,
                      }}
                      title={`${formatStageLabel(sc.stage)}: ${sc.count}`}
                    />
                  ) : null,
                )}
              </div>
              <div className="dash-stage-legend-grid">
                {data.stage_counts.map((sc) => (
                  <button
                    key={sc.stage}
                    type="button"
                    className={`dash-stage-chip${
                      sc.stage === "blocked" && sc.count > 0
                        ? " is-blocked"
                        : ""
                    }${sc.count === 0 ? " is-empty" : ""}`}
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
        </div>

        {/* Right Column: Active Agents & Runs + Active Goals */}
        <div className="dash-col">
          <section className="dash-surface" aria-label="Agent Pulse">
            <div className="dash-surface-head">
              <div className="dash-surface-title-group">
                <h2 className="dash-surface-title">Running Now</h2>
                <span className="dash-inline-meta">
                  {data.agent_pulse.busy > 0
                    ? `${data.agent_pulse.busy} active`
                    : "All idle"}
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

            <div className="dash-subsection-body">
              {data.agent_pulse.active_executions.length === 0 ? (
                <div className="dash-quiet-empty">
                  No agents are currently executing a ticket.
                </div>
              ) : (
                <div className="dash-compact-list">
                  {data.agent_pulse.active_executions.map((exec) => (
                    <button
                      key={exec.execution_id}
                      type="button"
                      className="dash-activity-row"
                      onClick={() =>
                        void navigate({
                          to: "/board",
                          search: { ticket: exec.ticket_id },
                        })
                      }
                    >
                      <span className="dash-pulse-dot" aria-hidden="true" />
                      <div className="dash-activity-copy">
                        <div className="dash-activity-title">
                          {exec.ticket_title}
                        </div>
                        <div className="dash-activity-meta">
                          {exec.agent_name} · {formatRuntimeLabel(exec.runtime)}
                        </div>
                      </div>
                      <span className="dash-time-meta">
                        {formatRelativeTime(exec.started_at)}
                      </span>
                      <span className="dash-chevron" aria-hidden="true">
                        ›
                      </span>
                    </button>
                  ))}
                </div>
              )}
            </div>

            <div className="dash-surface-foot dash-runtime-foot">
              {data.agent_pulse.by_runtime.map((rt) => (
                <span key={rt.runtime} className="dash-runtime-chip">
                  <span
                    className={`dash-runtime-dot${rt.busy > 0 ? " busy" : rt.online > 0 ? " online" : ""}`}
                    aria-hidden="true"
                  />
                  {formatRuntimeLabel(rt.runtime)}{" "}
                  <strong>
                    {rt.online}/{rt.total}
                  </strong>
                </span>
              ))}
            </div>
          </section>

          <section className="dash-surface" aria-label="Active Goals">
            <div className="dash-surface-head">
              <div className="dash-surface-title-group">
                <h2 className="dash-surface-title">Active Goals</h2>
                <span className="dash-inline-meta">
                  {data.active_goals.length} active
                </span>
              </div>
              <button
                type="button"
                className="dash-text-link"
                onClick={() => void navigate({ to: "/goals" })}
              >
                All goals →
              </button>
            </div>

            {visibleGoals.length === 0 ? (
              <div className="dash-quiet-empty">
                No active goals in this workspace yet.
              </div>
            ) : (
              <div className="dash-compact-list">
                {visibleGoals.map((goal) => {
                  const pct =
                    goal.total_tickets > 0
                      ? Math.round(
                          (goal.done_tickets / goal.total_tickets) * 100,
                        )
                      : 0;
                  const alert = goalAlertBadge(goal);
                  return (
                    <button
                      key={goal.id}
                      type="button"
                      className="dash-goal-row"
                      onClick={() =>
                        void navigate({
                          to: "/board",
                          search: { goalId: goal.id },
                        })
                      }
                    >
                      <div className="dash-goal-copy">
                        <div className="dash-goal-row-main">
                          <span className="dash-goal-row-title">
                            {goal.title}
                          </span>
                          {alert ? (
                            <span className={`dash-tag tone-${alert.tone}`}>
                              {alert.label}
                            </span>
                          ) : null}
                        </div>
                        <div className="dash-goal-sub">
                          {formatElapsedOverLimit(
                            goal.usage.active_secs,
                            goal.guardrails.max_active_secs,
                          )}{" "}
                          · {goal.usage.attempts}/{goal.guardrails.max_attempts}{" "}
                          attempts
                        </div>
                      </div>
                      <div className="dash-goal-row-progress">
                        <span className="dash-muted">
                          {goal.done_tickets}/{goal.total_tickets}
                        </span>
                        <span className="dash-mini-track" aria-hidden="true">
                          <span
                            className="dash-mini-fill"
                            style={{ width: `${pct}%` }}
                          />
                        </span>
                      </div>
                    </button>
                  );
                })}
              </div>
            )}
          </section>
        </div>
      </div>
    </div>
  );
}
