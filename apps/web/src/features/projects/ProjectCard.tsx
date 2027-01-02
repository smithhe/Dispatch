import { formatRelativeTime, resolveProductName } from "../../lib/format";
import type { OwnerProjectDetail } from "../../types";
import { ProjectGuardrailGauges } from "./ProjectGuardrailGauges";
import { ProjectScopePanel } from "./ProjectScopePanel";
import {
  clampPercent,
  formatProjectStatusLabel,
  projectStatusPillClass,
} from "./projectFormat";

export function ProjectCard({
  project,
  isResuming,
  onViewTickets,
  onResume,
  onHalt,
}: {
  project: OwnerProjectDetail;
  isResuming: boolean;
  onViewTickets: (project: OwnerProjectDetail) => void;
  onResume: (project: OwnerProjectDetail) => void;
  onHalt: (project: OwnerProjectDetail) => void;
}) {
  const progressPct = clampPercent(
    project.done_tickets,
    project.total_tickets,
  );
  const isExceeded = project.guardrail_status.status === "exceeded";

  return (
    <article
      className={`proj-card${
        project.stopped || isExceeded ? " proj-card-alert" : ""
      }`}
      aria-label={`Project ${project.title}`}
    >
      <div className="proj-card-head">
        <div className="proj-card-eyebrow-row">
          <span className="proj-product-tag">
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
            {resolveProductName(
              project.product_id,
              project.product_name,
            )}
          </span>
          <div className="proj-status-badges">
            <span
              className={projectStatusPillClass(
                project.status,
                project.stopped,
              )}
            >
              {project.stopped
                ? "Stopped"
                : formatProjectStatusLabel(project.status)}
            </span>
            {isExceeded ? (
              <span className="pill pill-stopped">
                Limit Exceeded
              </span>
            ) : null}
          </div>
        </div>

        <h2
          className="proj-card-title"
          title={`Project ID: ${project.id}`}
        >
          {project.title}
        </h2>

        <div className="proj-objective-box">
          <span className="proj-subcard-label">Agent brief</span>
          <p
            className={`proj-objective-text${!project.description ? " is-empty" : ""}`}
          >
            {project.description ||
              "No project objective written yet."}
          </p>
        </div>
      </div>

      {/* Ticket progress */}
      <div className="proj-progress-block">
        <div className="proj-progress-top">
          <span className="proj-progress-count">
            <strong>{project.done_tickets}</strong> /{" "}
            {project.total_tickets} tickets done
          </span>
          <div className="proj-progress-pills">
            {project.in_progress_tickets > 0 ? (
              <span className="proj-mini-stat is-running">
                {project.in_progress_tickets} in progress
              </span>
            ) : null}
            {project.blocked_tickets > 0 ? (
              <span className="proj-mini-stat is-blocked">
                {project.blocked_tickets} blocked
              </span>
            ) : null}
          </div>
        </div>
        <div className="proj-progress-track">
          <div
            className="proj-progress-fill"
            style={{ width: `${progressPct}%` }}
          />
        </div>
      </div>

      <ProjectScopePanel project={project} />

      <ProjectGuardrailGauges project={project} isExceeded={isExceeded} />

      {project.stopped && project.stop_reason ? (
        <div className="form-error">
          Stop reason: {project.stop_reason}
        </div>
      ) : null}

      <div className="proj-card-footer">
        <span className="proj-updated-time">
          Updated {formatRelativeTime(project.updated_at)}
        </span>
        <div className="proj-footer-actions">
          <button
            type="button"
            className="roster-action-btn"
            onClick={() => onViewTickets(project)}
          >
            View Tickets ↗
          </button>
          {project.stopped ? (
            <button
              type="button"
              className="proj-resume-btn"
              disabled={isResuming}
              onClick={() => onResume(project)}
            >
              {isResuming ? "Resuming..." : "Resume Project"}
            </button>
          ) : (
            <button
              type="button"
              className="proj-stop-btn"
              onClick={() => onHalt(project)}
            >
              Halt Project
            </button>
          )}
        </div>
      </div>
    </article>
  );
}
