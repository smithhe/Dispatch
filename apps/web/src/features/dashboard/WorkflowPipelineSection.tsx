import type { useNavigate } from "@tanstack/react-router";
import { formatStageLabel } from "../../lib/format";
import type { StageCount } from "../../types";
import { stageSegmentClass } from "./dashboardFormat";

export function WorkflowPipelineSection({
  pipelineStageCounts,
  pipelineTicketTotal,
  archivedDoneCount,
  navigate,
}: {
  pipelineStageCounts: StageCount[];
  pipelineTicketTotal: number;
  archivedDoneCount: number;
  navigate: ReturnType<typeof useNavigate>;
}) {
  return (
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
  );
}
