import { formatGuardrailDuration } from "../../lib/meta";
import type { OwnerProductDetail } from "../../types";
import { formatCeilingHoursInput } from "./projectFormat";
import type { NewProjectModalState } from "./useNewProjectModal";

export function NewProjectGuardrailFields({
  form,
  selectedProduct,
}: {
  form: NewProjectModalState;
  selectedProduct: OwnerProductDetail;
}) {
  const {
    projectMaxActiveHours,
    setProjectMaxActiveHours,
    setUseCeilingActiveSecs,
    projectMaxAttempts,
    setProjectMaxAttempts,
    projectMaxReviewRounds,
    setProjectMaxReviewRounds,
  } = form;

  return (
    <div className="goal-scope-section">
      <div className="goal-scope-head">
        <div>
          <div className="proj-subcard-label">Guardrails</div>
          <span className="goal-scope-hint">
            Ceiling:{" "}
            {formatGuardrailDuration(
              selectedProduct.project_guardrails.max_active_secs,
            )}{" "}
            · {selectedProduct.project_guardrails.max_attempts}{" "}
            attempts ·{" "}
            {selectedProduct.project_guardrails.max_review_rounds}{" "}
            reviews
          </span>
        </div>
        <button
          type="button"
          className="roster-inline-link"
          onClick={() => {
            setProjectMaxActiveHours(
              formatCeilingHoursInput(
                selectedProduct.project_guardrails.max_active_secs,
              ),
            );
            setUseCeilingActiveSecs(true);
            setProjectMaxAttempts(
              String(
                selectedProduct.project_guardrails.max_attempts,
              ),
            );
            setProjectMaxReviewRounds(
              String(
                selectedProduct.project_guardrails.max_review_rounds,
              ),
            );
          }}
        >
          Use Product ceiling
        </button>
      </div>

      <div className="goal-guardrail-inputs">
        <div className="form-field">
          <label htmlFor="project-max-active-hours">
            Active Time (hrs)
          </label>
          <input
            id="project-max-active-hours"
            type="number"
            step="any"
            min="0"
            max={
              selectedProduct.project_guardrails.max_active_secs /
              3600
            }
            className="field-input inbox-field-control"
            value={projectMaxActiveHours}
            onChange={(e) => {
              setUseCeilingActiveSecs(false);
              setProjectMaxActiveHours(e.target.value);
            }}
            placeholder={`Max ${formatCeilingHoursInput(selectedProduct.project_guardrails.max_active_secs)}`}
          />
        </div>
        <div className="form-field">
          <label htmlFor="project-max-attempts">Max Attempts</label>
          <input
            id="project-max-attempts"
            type="number"
            min="1"
            max={selectedProduct.project_guardrails.max_attempts}
            className="field-input inbox-field-control"
            value={projectMaxAttempts}
            onChange={(e) => setProjectMaxAttempts(e.target.value)}
            placeholder={`Max ${selectedProduct.project_guardrails.max_attempts}`}
          />
        </div>
        <div className="form-field">
          <label htmlFor="project-max-reviews">Review Rounds</label>
          <input
            id="project-max-reviews"
            type="number"
            min="1"
            max={
              selectedProduct.project_guardrails.max_review_rounds
            }
            className="field-input inbox-field-control"
            value={projectMaxReviewRounds}
            onChange={(e) =>
              setProjectMaxReviewRounds(e.target.value)
            }
            placeholder={`Max ${selectedProduct.project_guardrails.max_review_rounds}`}
          />
        </div>
      </div>
    </div>
  );
}
