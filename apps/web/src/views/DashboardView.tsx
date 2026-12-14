import { useQuery } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import {
  formatRelativeTime,
  formatRuntimeLabel,
  formatStageLabel,
  outcomePillClass,
} from "../lib/format";
import {
  formatElapsedOverLimit,
  formatGuardrailDuration,
  isServerMeta,
} from "../lib/meta";
import type { AttentionItem, DashboardGoalSummary } from "../types";

function gaugeTone(ratio: number): "" | "warn" | "danger" {
  if (ratio >= 0.95) return "danger";
  if (ratio >= 0.75) return "warn";
  return "";
}

function clampPercent(current: number, limit: number): number {
  if (limit <= 0) return 0;
  return Math.min(100, Math.max(0, Math.round((current / limit) * 100)));
}

function attentionPill(kind: AttentionItem["kind"]): {
  label: string;
  className: string;
} {
  switch (kind) {
    case "blocked_ticket":
      return { label: "Blocked", className: "pill pill-blocked" };
    case "execution_hold":
      return { label: "Hold", className: "pill pill-stopped" };
    case "pending_decision":
      return { label: "Decision", className: "pill pill-review" };
    case "pending_question":
      return { label: "Question", className: "pill pill-running" };
    case "stop_control":
      return { label: "Stopped", className: "pill pill-stopped" };
  }
}

function GoalGuardrailCard({
  goal,
  onOpenGoal,
}: {
  goal: DashboardGoalSummary;
  onOpenGoal: (goalId: string) => void;
}) {
  const timeRatio =
    goal.guardrails.max_active_secs > 0
      ? goal.usage.active_secs / goal.guardrails.max_active_secs
      : 0;
  const attemptsRatio =
    goal.guardrails.max_attempts > 0
      ? goal.usage.attempts / goal.guardrails.max_attempts
      : 0;
  const reviewsRatio =
    goal.guardrails.max_review_rounds > 0
      ? goal.usage.review_rounds / goal.guardrails.max_review_rounds
      : 0;

  return (
    <div className="goal-card">
      <div className="goal-card-head">
        <div>
          <div className="goal-title">{goal.title}</div>
          <div className="goal-meta">
            {goal.project_id} · {goal.done_tickets}/{goal.total_tickets} done
            {goal.blocked_tickets > 0
              ? ` · ${goal.blocked_tickets} blocked`
              : ""}
          </div>
        </div>
        <div className="pill-group">
          {goal.stopped ? (
            <span className="pill pill-stopped">Stopped</span>
          ) : null}
          {goal.guardrail_status.status === "exceeded" ? (
            <span className="pill pill-stopped">Limit Exceeded</span>
          ) : (
            <span className="pill pill-done">Within Guardrails</span>
          )}
        </div>
      </div>

      <div className="gauge-list">
        <div className="gauge-row">
          <div className="gauge-label-row">
            <span>Active Time</span>
            <span>
              {formatElapsedOverLimit(
                goal.usage.active_secs,
                goal.guardrails.max_active_secs,
              )}
            </span>
          </div>
          <div className="gauge-track">
            <div
              className={`gauge-fill ${gaugeTone(timeRatio)}`}
              style={{
                width: `${clampPercent(
                  goal.usage.active_secs,
                  goal.guardrails.max_active_secs,
                )}%`,
              }}
            />
          </div>
        </div>

        <div className="gauge-row">
          <div className="gauge-label-row">
            <span>Attempts</span>
            <span>
              {goal.usage.attempts} / {goal.guardrails.max_attempts}
            </span>
          </div>
          <div className="gauge-track">
            <div
              className={`gauge-fill ${gaugeTone(attemptsRatio)}`}
              style={{
                width: `${clampPercent(
                  goal.usage.attempts,
                  goal.guardrails.max_attempts,
                )}%`,
              }}
            />
          </div>
        </div>

        <div className="gauge-row">
          <div className="gauge-label-row">
            <span>Review Rounds</span>
            <span>
              {goal.usage.review_rounds} / {goal.guardrails.max_review_rounds}
            </span>
          </div>
          <div className="gauge-track">
            <div
              className={`gauge-fill ${gaugeTone(reviewsRatio)}`}
              style={{
                width: `${clampPercent(
                  goal.usage.review_rounds,
                  goal.guardrails.max_review_rounds,
                )}%`,
              }}
            />
          </div>
        </div>
      </div>

      <div className="toolbar-row">
        <span className="ticket-id">
          Updated {formatRelativeTime(goal.updated_at)}
        </span>
        <button
          type="button"
          className="btn btn-sm"
          onClick={() => onOpenGoal(goal.id)}
        >
          View on Board
        </button>
      </div>
    </div>
  );
}

export function DashboardView() {
  const api = useWorkspaceApi();
  const navigate = useNavigate();

  const metaQuery = useQuery({
    queryKey: ["server-meta"],
    queryFn: ({ signal }) => api.getMeta(signal),
    staleTime: 60_000,
    retry: false,
  });
  const serverMeta =
    metaQuery.data && isServerMeta(metaQuery.data) ? metaQuery.data : null;

  const dashboardQuery = useQuery({
    queryKey: ["dashboard"],
    queryFn: ({ signal }) => api.getDashboard(undefined, signal),
    staleTime: 15_000,
    refetchInterval: 20_000,
    refetchIntervalInBackground: false,
    retry: false,
  });

  if (dashboardQuery.isLoading && !dashboardQuery.data) {
    return (
      <section className="placeholder-card">
        <h1>Dashboard</h1>
        <p>Loading workspace pulse, attention items, and active goals...</p>
      </section>
    );
  }

  if (!dashboardQuery.data) {
    const isUnauth =
      dashboardQuery.error instanceof ApiError &&
      dashboardQuery.error.status === 401;
    return (
      <>
        <div className="view-header">
          <div>
            <h1 className="view-title">Dashboard</h1>
            <p className="view-subtitle">
              Organization command center for attention triage, agent pulse, and
              goal guardrails
            </p>
          </div>
        </div>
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
      </>
    );
  }

  const data = dashboardQuery.data;

  function handleAttentionClick(item: AttentionItem) {
    if (item.ticket_id) {
      void navigate({ to: "/board", search: { ticket: item.ticket_id } });
    } else if (item.goal_id) {
      void navigate({ to: "/board", search: { goalId: item.goal_id } });
    } else {
      void navigate({ to: "/inbox" });
    }
  }

  return (
    <>
      <div className="view-header">
        <div>
          <h1 className="view-title">Dashboard</h1>
          <p className="view-subtitle">
            Attention triage, 3-runtime agent pulse, and goal guardrail budgets
          </p>
        </div>
        <div className="pill-group">
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void navigate({ to: "/board" })}
          >
            Open Board
          </button>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void dashboardQuery.refetch()}
          >
            Refresh
          </button>
        </div>
      </div>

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

      {/* Stage Counts Strip */}
      <section className="stage-bar" aria-label="Organization stage counts">
        {data.stage_counts.map((sc) => (
          <button
            key={sc.stage}
            type="button"
            className={`kpi-box${sc.stage === "blocked" && sc.count > 0 ? " warning" : ""}`}
            style={{ textAlign: "left", cursor: "pointer", font: "inherit" }}
            onClick={() =>
              void navigate({ to: "/board", search: { stage: sc.stage } })
            }
          >
            <span className="kpi-value">{sc.count}</span>
            <span className="kpi-label">{formatStageLabel(sc.stage)}</span>
          </button>
        ))}
      </section>

      <div className="dashboard-grid">
        {/* Attention Required / Inbox Summary */}
        <section
          className="dash-card dash-card-wide"
          aria-label="Attention Required"
        >
          <div className="dash-card-head">
            <h2 className="dash-card-title">Attention Required</h2>
            <span
              className={
                data.attention.total_attention_count > 0
                  ? "pill pill-blocked"
                  : "pill pill-done"
              }
            >
              {data.attention.total_attention_count} open
            </span>
          </div>

          <div className="kpi-strip">
            <div
              className={`kpi-box${data.attention.blocked_tickets > 0 ? " warning" : ""}`}
            >
              <span className="kpi-value">
                {data.attention.blocked_tickets}
              </span>
              <span className="kpi-label">Blocked Tickets</span>
            </div>
            <div className="kpi-box">
              <span className="kpi-value">
                {data.attention.pending_decisions}
              </span>
              <span className="kpi-label">Pending Decisions</span>
            </div>
            <div className="kpi-box">
              <span className="kpi-value">
                {data.attention.pending_questions}
              </span>
              <span className="kpi-label">Questions</span>
            </div>
            <div
              className={`kpi-box${data.attention.active_holds > 0 ? " danger" : ""}`}
            >
              <span className="kpi-value">{data.attention.active_holds}</span>
              <span className="kpi-label">Active Holds</span>
            </div>
            <div
              className={`kpi-box${data.attention.stopped_tickets + data.attention.stopped_goals > 0 ? " danger" : ""}`}
            >
              <span className="kpi-value">
                {data.attention.stopped_tickets + data.attention.stopped_goals}
              </span>
              <span className="kpi-label">Active Stops</span>
            </div>
          </div>

          <div className="attention-list">
            {data.attention.items.length === 0 ? (
              <div className="kanban-empty">
                All clear — no blocked tickets, pending decisions, or active
                holds.
              </div>
            ) : (
              data.attention.items.map((item) => {
                const badge = attentionPill(item.kind);
                return (
                  <button
                    key={item.id}
                    type="button"
                    className="attention-item"
                    onClick={() => handleAttentionClick(item)}
                  >
                    <div>
                      <div className="attention-item-title">{item.title}</div>
                      <div className="attention-item-summary">
                        {item.summary}
                      </div>
                    </div>
                    <span className={badge.className}>{badge.label}</span>
                  </button>
                );
              })
            )}
          </div>

          {data.attention.items.length <
          data.attention.total_attention_count ? (
            <div className="toolbar-row">
              <span className="view-subtitle">
                Showing {data.attention.items.length} of{" "}
                {data.attention.total_attention_count} attention items.
              </span>
              <button
                type="button"
                className="btn btn-sm btn-ghost"
                onClick={() => void navigate({ to: "/inbox" })}
              >
                Open Inbox
              </button>
            </div>
          ) : null}
        </section>

        {/* Agent Pulse across 3 runtimes */}
        <section className="dash-card dash-card-narrow" aria-label="Agent Pulse">
          <div className="dash-card-head">
            <h2 className="dash-card-title">Agent Pulse</h2>
            <span className="pill">
              {data.agent_pulse.online}/{data.agent_pulse.total_agents} online
            </span>
          </div>

          <div className="kpi-strip">
            <div className="kpi-box">
              <span className="kpi-value">{data.agent_pulse.busy}</span>
              <span className="kpi-label">Busy</span>
            </div>
            <div className="kpi-box">
              <span className="kpi-value">{data.agent_pulse.idle}</span>
              <span className="kpi-label">Idle</span>
            </div>
            <div className="kpi-box">
              <span className="kpi-value">{data.agent_pulse.offline}</span>
              <span className="kpi-label">Offline</span>
            </div>
          </div>

          <div className="runtime-grid">
            {data.agent_pulse.by_runtime.map((rt) => (
              <div key={rt.runtime} className="runtime-card">
                <div className="runtime-name">
                  {formatRuntimeLabel(rt.runtime)}
                </div>
                <div className="runtime-stats">
                  <span>{rt.busy} busy</span>
                  <span>·</span>
                  <span>{rt.idle} idle</span>
                  <span>·</span>
                  <span>{rt.offline} off</span>
                </div>
              </div>
            ))}
          </div>

          <div className="attention-list">
            <div className="detail-section-title">
              Active Executions ({data.agent_pulse.active_executions.length})
            </div>
            {data.agent_pulse.active_executions.length === 0 ? (
              <div className="kanban-empty">
                No active executions currently running.
              </div>
            ) : (
              data.agent_pulse.active_executions.map((exec) => (
                <button
                  key={exec.execution_id}
                  type="button"
                  className="attention-item"
                  onClick={() =>
                    void navigate({
                      to: "/board",
                      search: { ticket: exec.ticket_id },
                    })
                  }
                >
                  <div>
                    <div className="attention-item-title">
                      {exec.ticket_title}
                    </div>
                    <div className="attention-item-summary">
                      {exec.agent_name} · {formatRuntimeLabel(exec.runtime)}
                    </div>
                  </div>
                  <span className={outcomePillClass(exec.outcome)}>
                    {exec.outcome}
                  </span>
                </button>
              ))
            )}
          </div>
        </section>

        {/* Active Goals + Guardrails */}
        <section
          className="dash-card dash-card-full"
          aria-label="Active Goals"
        >
          <div className="dash-card-head">
            <h2 className="dash-card-title">Active Goals &amp; Guardrails</h2>
            <span className="pill">
              Default ceiling:{" "}
              {serverMeta
                ? `${formatGuardrailDuration(serverMeta.goal_guardrails.max_active_secs)} / ${serverMeta.goal_guardrails.max_attempts} attempts / ${serverMeta.goal_guardrails.max_review_rounds} review rounds`
                : "4h / 15 attempts / 3 review rounds"}
            </span>
          </div>

          {data.active_goals.length === 0 ? (
            <div className="kanban-empty">
              No active goals in this organization yet.
            </div>
          ) : (
            <div className="goals-grid">
              {data.active_goals.map((goal) => (
                <GoalGuardrailCard
                  key={goal.id}
                  goal={goal}
                  onOpenGoal={(goalId) =>
                    void navigate({ to: "/board", search: { goalId } })
                  }
                />
              ))}
            </div>
          )}
        </section>
      </div>
    </>
  );
}
