import { useMemo } from "react";
import { useQuery } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import { consolidateAttentionItems } from "../features/dashboard/attention";
import { AttentionSection } from "../features/dashboard/AttentionSection";
import { DashboardHeader } from "../features/dashboard/DashboardHeader";
import {
  summarizeAttention,
  summarizePipeline,
} from "../features/dashboard/dashboardSummary";
import { OverviewStrip } from "../features/dashboard/OverviewStrip";
import { ProductsSection } from "../features/dashboard/ProductsSection";
import { RunningNowSection } from "../features/dashboard/RunningNowSection";
import { WorkflowPipelineSection } from "../features/dashboard/WorkflowPipelineSection";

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
  const attentionCount = consolidatedAttention.length;
  const {
    archivedDoneCount,
    pipelineStageCounts,
    pipelineTicketTotal,
    inProgressCount,
    inReviewCount,
    inFlightCount,
  } = summarizePipeline(data);
  const { hasInboxItems, attentionBreakdown, needsYouTone } =
    summarizeAttention(data.attention, attentionCount);

  return (
    <div className="dashboard-page">
      {/* Calm Entrance Header */}
      <DashboardHeader
        attentionCount={attentionCount}
        hasInboxItems={hasInboxItems}
        isFetching={dashboardQuery.isFetching}
        onRefresh={() => void dashboardQuery.refetch()}
        navigate={navigate}
      />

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
      <OverviewStrip
        attentionCount={attentionCount}
        attentionBreakdown={attentionBreakdown}
        needsYouTone={needsYouTone}
        inFlightCount={inFlightCount}
        inProgressCount={inProgressCount}
        inReviewCount={inReviewCount}
        agentPulse={data.agent_pulse}
        navigate={navigate}
      />

      {/* Main Full-Width 60/40 Split */}
      <div className="dash-main-grid">
        {/* Left Column: Needs Attention + Workflow Pipeline */}
        <div className="dash-col">
          <AttentionSection
            attention={data.attention}
            consolidatedAttention={consolidatedAttention}
            attentionBreakdown={attentionBreakdown}
            navigate={navigate}
          />

          {/* Workflow Pipeline Summary */}
          <WorkflowPipelineSection
            pipelineStageCounts={pipelineStageCounts}
            pipelineTicketTotal={pipelineTicketTotal}
            archivedDoneCount={archivedDoneCount}
            navigate={navigate}
          />

          {data.products.length > 0 ? (
            <ProductsSection products={data.products} navigate={navigate} />
          ) : null}
        </div>

        {/* Right Column: Running Now */}
        <div className="dash-col">
          <RunningNowSection
            agentPulse={data.agent_pulse}
            navigate={navigate}
          />
        </div>
      </div>
    </div>
  );
}
