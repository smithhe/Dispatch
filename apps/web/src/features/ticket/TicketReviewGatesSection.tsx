import type { OwnerTicketDetailResponse } from "../../types";

export function TicketReviewGatesSection({
  detail,
}: {
  detail: OwnerTicketDetailResponse;
}) {
  return (
    <section className="detail-sub-group">
      <h3 className="detail-section-title">
        Review Gates ({detail.review_gates.length})
      </h3>
      {detail.review_gates.length === 0 ? (
        <div className="detail-empty-hint">
          No pull request review gates linked yet.
        </div>
      ) : (
        <div className="detail-card-list">
          {detail.review_gates.map((gate) => (
            <div
              key={`${gate.repository}#${gate.pr_number}`}
              className="detail-item-card"
            >
              <div className="detail-item-top">
                <strong className="detail-item-title">
                  {gate.repository}#{gate.pr_number}
                </strong>
                <span
                  className={
                    gate.status === "approved"
                      ? "pill pill-done"
                      : gate.status === "changes_requested"
                        ? "pill pill-stopped"
                        : "pill pill-review"
                  }
                >
                  {gate.status === "approved"
                    ? "Approved"
                    : gate.status === "changes_requested"
                      ? "Changes Requested"
                      : "Pending Approvals"}
                </span>
              </div>
              <div className="detail-item-meta">
                Commit {gate.head_sha.slice(0, 10)} (gen{" "}
                {gate.head_generation}) · Approvals:{" "}
                {gate.current_approvals}/
                {gate.required_approvals}
              </div>
            </div>
          ))}
        </div>
      )}
    </section>
  );
}
