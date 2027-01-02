import { resolveProductName } from "../../lib/format";
import type {
  OwnerAgentDetail,
  OwnerProductDetail,
  OwnerProjectDetail,
} from "../../types";
import type { NewRoutineModalState } from "./useNewRoutineModal";

export function NewRoutineFields({
  form,
  products,
  projects,
  agents,
}: {
  form: NewRoutineModalState;
  products: OwnerProductDetail[];
  projects: OwnerProjectDetail[];
  agents: OwnerAgentDetail[];
}) {
  const {
    allProductsArchived,
    routineProductId,
    routineProjectId,
    setRoutineProjectId,
    routineAgentId,
    setRoutineAgentId,
    routineName,
    setRoutineName,
    routineCron,
    setRoutineCron,
    routinePrompt,
    setRoutinePrompt,
    handleSelectRoutineProduct,
  } = form;

  return (
    <>
      <div className="form-row-2">
        <div className="form-field">
          <label htmlFor="routine-product">Product</label>
          <select
            id="routine-product"
            className="field-select inbox-field-control"
            value={routineProductId}
            disabled={allProductsArchived}
            onChange={(e) => handleSelectRoutineProduct(e.target.value)}
          >
            {allProductsArchived ? (
              <option value="">No active products available</option>
            ) : null}
            {products.map((p) => (
              <option
                key={p.product_id}
                value={p.product_id}
                disabled={p.status === "archived"}
              >
                {resolveProductName(p.product_id, p.name)}
                {p.status === "archived" ? " (Archived)" : ""}
              </option>
            ))}
          </select>
          {allProductsArchived ? (
            <span className="field-hint" role="status">
              All products are archived. Unarchive or create a product
              to schedule routines.
            </span>
          ) : null}
        </div>
        <div className="form-field">
          <label htmlFor="routine-cron">Cron (5-field)</label>
          <input
            id="routine-cron"
            className="field-input inbox-field-control mono-ref"
            value={routineCron}
            onChange={(e) => setRoutineCron(e.target.value)}
            placeholder="0 9 * * 1-5"
          />
        </div>
      </div>

      <div className="form-field">
        <label htmlFor="routine-name">Routine Name</label>
        <input
          id="routine-name"
          className="field-input inbox-field-control"
          value={routineName}
          onChange={(e) => setRoutineName(e.target.value)}
          placeholder="Weekday dependency audit"
        />
      </div>

      <div className="form-row-2">
        <div className="form-field">
          <label htmlFor="routine-project-select">Project (optional)</label>
          <select
            id="routine-project-select"
            className="field-select inbox-field-control"
            value={routineProjectId}
            onChange={(e) => setRoutineProjectId(e.target.value)}
          >
            <option value="">None</option>
            {projects
              .filter(
                (p) =>
                  p.product_id === routineProductId &&
                  p.status !== "completed" &&
                  p.status !== "cancelled",
              )
              .map((p) => (
                <option key={p.id} value={p.id}>
                  {p.title}
                </option>
              ))}
          </select>
        </div>
        <div className="form-field">
          <label htmlFor="routine-agent">Agent (optional)</label>
          <select
            id="routine-agent"
            className="field-select inbox-field-control"
            value={routineAgentId}
            onChange={(e) => setRoutineAgentId(e.target.value)}
          >
            <option value="">Unassigned</option>
            {agents.map((a) => (
              <option key={a.id} value={a.id}>
                {a.name}
              </option>
            ))}
          </select>
        </div>
      </div>

      <div className="form-field">
        <label htmlFor="routine-prompt">Prompt Template</label>
        <textarea
          id="routine-prompt"
          className="field-textarea inbox-note-input"
          rows={3}
          value={routinePrompt}
          onChange={(e) => setRoutinePrompt(e.target.value)}
          placeholder="Describe the recurring check or workflow..."
        />
      </div>
    </>
  );
}
