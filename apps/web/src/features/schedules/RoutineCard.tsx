import type { useNavigate } from "@tanstack/react-router";
import {
  formatAgentInitials,
  formatRelativeTime,
  resolveProductName,
} from "../../lib/format";
import type { OwnerProjectDetail, OwnerRoutineItem } from "../../types";
import { formatCronSummary, formatFutureRelativeTime } from "./scheduleFormat";

export function RoutineCard({
  routine,
  linkedProject,
  isToggling,
  onToggle,
  navigate,
}: {
  routine: OwnerRoutineItem;
  linkedProject: OwnerProjectDetail | undefined;
  isToggling: boolean;
  onToggle: (routine: OwnerRoutineItem) => void;
  navigate: ReturnType<typeof useNavigate>;
}) {
  const cronSummary = formatCronSummary(routine.schedule_cron);

  return (
    <article
      className={`routine-card${routine.enabled ? " is-enabled" : " is-paused"}`}
      aria-label={`Routine ${routine.name}`}
    >
      <div className="routine-card-head">
        <div className="routine-head-copy">
          <h2
            className="routine-title"
            title={`Routine ID: ${routine.id}`}
          >
            {routine.name}
          </h2>
          <div className="routine-schedule-row">
            <code className="routine-cron-pill">
              {routine.schedule_cron}
            </code>
            {cronSummary ? (
              <span className="routine-cron-human">
                {cronSummary}
              </span>
            ) : null}
          </div>
        </div>
        <div className="routine-head-actions">
          <span
            className={
              routine.enabled ? "pill pill-done" : "pill pill-blocked"
            }
          >
            {routine.enabled ? "Enabled" : "Paused"}
          </span>
          <button
            type="button"
            className="roster-action-btn"
            disabled={isToggling}
            onClick={() => onToggle(routine)}
          >
            {routine.enabled ? "Pause" : "Resume"}
          </button>
        </div>
      </div>

      <div className="routine-prompt-box">
        <span className="proj-subcard-label">Prompt template</span>
        <p className="routine-prompt-text">
          {routine.prompt_template}
        </p>
      </div>

      <div className="routine-footer">
        <div className="routine-meta-chips">
          <span className="inbox-ctx-chip" title="Product">
            <svg
              width="12"
              height="12"
              viewBox="0 0 16 16"
              fill="none"
              aria-hidden="true"
            >
              <path
                d="M8 1.8l5.5 3.1v6.2L8 14.2l-5.5-3.1V4.9L8 1.8z"
                stroke="currentColor"
                strokeWidth="1.35"
                strokeLinejoin="round"
              />
            </svg>
            <span>
              {resolveProductName(
                routine.product_id,
                routine.product_name,
              )}
            </span>
          </span>

          {linkedProject ? (
            <button
              type="button"
              className="inbox-ctx-link"
              onClick={() =>
                void navigate({
                  to: "/board",
                  search: { projectId: linkedProject.id },
                })
              }
            >
              <span className="inbox-ctx-key">Project</span>
              <span className="inbox-ctx-val">
                {linkedProject.title}
              </span>
              <span className="inbox-ctx-arrow" aria-hidden="true">
                ↗
              </span>
            </button>
          ) : null}

          {routine.assigned_agent_name ? (
            <span className="inbox-ctx-chip" title="Assigned agent">
              <span className="inbox-monogram" aria-hidden="true">
                {formatAgentInitials(routine.assigned_agent_name)}
              </span>
              <span>{routine.assigned_agent_name}</span>
            </span>
          ) : null}
        </div>

        <div className="routine-run-times">
          {routine.last_run_at ? (
            <span>
              Last run {formatRelativeTime(routine.last_run_at)}
            </span>
          ) : null}
          {routine.next_run_at && routine.enabled ? (
            <span>
              Next run {formatFutureRelativeTime(routine.next_run_at)}
            </span>
          ) : null}
        </div>
      </div>
    </article>
  );
}
