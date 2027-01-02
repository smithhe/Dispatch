import { formatElapsedOverLimit } from "../../lib/meta";
import type { OwnerProjectDetail } from "../../types";
import { clampPercent, gaugeTone } from "./projectFormat";

export function ProjectGuardrailGauges({
  project,
  isExceeded,
}: {
  project: OwnerProjectDetail;
  isExceeded: boolean;
}) {
  const timeRatio =
    project.guardrails.max_active_secs > 0
      ? project.usage.active_secs / project.guardrails.max_active_secs
      : 0;
  const attemptsRatio =
    project.guardrails.max_attempts > 0
      ? project.usage.attempts / project.guardrails.max_attempts
      : 0;
  const reviewsRatio =
    project.guardrails.max_review_rounds > 0
      ? project.usage.review_rounds / project.guardrails.max_review_rounds
      : 0;

  return (
    <div className="proj-subcard">
      <div className="proj-subcard-head">
        <span className="proj-subcard-label">Guardrails</span>
        <span
          className={`proj-guardrail-pill${
            isExceeded ? " is-exceeded" : " is-ok"
          }`}
        >
          <span
            className="proj-guardrail-dot"
            aria-hidden="true"
          />
          {isExceeded ? "Limit exceeded" : "Within limits"}
        </span>
      </div>
      <div className="gauge-list">
        <div className="gauge-row">
          <div className="gauge-label-row">
            <span>Active Time</span>
            <span className="proj-gauge-val">
              {formatElapsedOverLimit(
                project.usage.active_secs,
                project.guardrails.max_active_secs,
              )}
            </span>
          </div>
          <div className="gauge-track">
            <div
              className={`gauge-fill ${gaugeTone(timeRatio)}`}
              style={{
                width: `${clampPercent(
                  project.usage.active_secs,
                  project.guardrails.max_active_secs,
                )}%`,
              }}
            />
          </div>
        </div>

        <div className="gauge-row">
          <div className="gauge-label-row">
            <span>Attempts</span>
            <span className="proj-gauge-val">
              {project.usage.attempts} / {project.guardrails.max_attempts}
            </span>
          </div>
          <div className="gauge-track">
            <div
              className={`gauge-fill ${gaugeTone(attemptsRatio)}`}
              style={{
                width: `${clampPercent(
                  project.usage.attempts,
                  project.guardrails.max_attempts,
                )}%`,
              }}
            />
          </div>
        </div>

        <div className="gauge-row">
          <div className="gauge-label-row">
            <span>Review Rounds</span>
            <span className="proj-gauge-val">
              {project.usage.review_rounds} /{" "}
              {project.guardrails.max_review_rounds}
            </span>
          </div>
          <div className="gauge-track">
            <div
              className={`gauge-fill ${gaugeTone(reviewsRatio)}`}
              style={{
                width: `${clampPercent(
                  project.usage.review_rounds,
                  project.guardrails.max_review_rounds,
                )}%`,
              }}
            />
          </div>
        </div>
      </div>
    </div>
  );
}
