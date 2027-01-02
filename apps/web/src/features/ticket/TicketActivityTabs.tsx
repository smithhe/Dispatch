import type { OwnerTicketDetailResponse, OwnerTicketSummary } from "../../types";
import { TicketChildTicketsSection } from "./TicketChildTicketsSection";
import type { TicketDetailTab } from "./ticketDetailTab";
import { TicketQuestionsSection } from "./TicketQuestionsSection";
import { TicketReviewGatesSection } from "./TicketReviewGatesSection";
import { TicketRunsSection } from "./TicketRunsSection";
import type { ResolveQuestionMutation } from "./useResolveQuestionMutation";
import type { TicketQuestionAnswers } from "./useTicketQuestionAnswers";

export function TicketActivityTabs({
  ticket,
  detail,
  activeTab,
  setActiveTab,
  answers,
  resolveQuestionMutation,
  requestLeave,
  onClose,
  onSelectTicket,
  onOpenInbox,
}: {
  ticket: OwnerTicketSummary;
  detail: OwnerTicketDetailResponse;
  activeTab: TicketDetailTab;
  setActiveTab: (tab: TicketDetailTab) => void;
  answers: TicketQuestionAnswers;
  resolveQuestionMutation: ResolveQuestionMutation;
  requestLeave: (leave: () => void) => void;
  onClose: () => void;
  onSelectTicket: (ticketId: string) => void;
  onOpenInbox?: () => void;
}) {
  const hasAnyActivity =
    detail.executions.length > 0 ||
    detail.review_gates.length > 0 ||
    detail.pending_questions.length > 0 ||
    detail.child_tickets.length > 0;

  return (
    <div className="detail-activity-block">
      <div className="detail-tabs" role="tablist" aria-label="Ticket context sections">
        <button
          type="button"
          role="tab"
          aria-selected={activeTab === "overview"}
          className={`detail-tab${activeTab === "overview" ? " active" : ""}`}
          onClick={() => setActiveTab("overview")}
        >
          Overview
        </button>
        <button
          type="button"
          role="tab"
          aria-selected={activeTab === "runs"}
          className={`detail-tab${activeTab === "runs" ? " active" : ""}`}
          onClick={() => setActiveTab("runs")}
        >
          Runs
          {detail.executions.length > 0 ? (
            <span className="detail-tab-count">
              {detail.executions.length}
            </span>
          ) : null}
        </button>
        <button
          type="button"
          role="tab"
          aria-selected={activeTab === "reviews"}
          className={`detail-tab${activeTab === "reviews" ? " active" : ""}`}
          onClick={() => setActiveTab("reviews")}
        >
          PR Reviews
          {detail.review_gates.length > 0 ? (
            <span className="detail-tab-count">
              {detail.review_gates.length}
            </span>
          ) : null}
        </button>
        <button
          type="button"
          role="tab"
          aria-selected={activeTab === "questions"}
          className={`detail-tab${activeTab === "questions" ? " active" : ""}`}
          onClick={() => setActiveTab("questions")}
        >
          Questions
          {detail.pending_questions.length > 0 ? (
            <span className="detail-tab-count">
              {detail.pending_questions.length}
            </span>
          ) : null}
        </button>
        <button
          type="button"
          role="tab"
          aria-selected={activeTab === "children"}
          className={`detail-tab${activeTab === "children" ? " active" : ""}`}
          onClick={() => setActiveTab("children")}
        >
          Sub-tickets
          {detail.child_tickets.length > 0 ? (
            <span className="detail-tab-count">
              {detail.child_tickets.length}
            </span>
          ) : null}
        </button>
      </div>

      <div className="detail-tab-panel">
        {activeTab === "overview" && !hasAnyActivity ? (
          <div className="detail-empty-hint">
            No runs, pull request gates, questions, or sub-tickets
            recorded yet.
          </div>
        ) : null}

        {/* Execution Runs */}
        {(activeTab === "runs" ||
          (activeTab === "overview" &&
            detail.executions.length > 0)) ? (
          <TicketRunsSection detail={detail} />
        ) : null}

        {/* Review Gates */}
        {(activeTab === "reviews" ||
          (activeTab === "overview" &&
            detail.review_gates.length > 0)) ? (
          <TicketReviewGatesSection detail={detail} />
        ) : null}

        {/* Clarification Questions */}
        {(activeTab === "questions" ||
          (activeTab === "overview" &&
            detail.pending_questions.length > 0)) ? (
          <TicketQuestionsSection
            ticket={ticket}
            detail={detail}
            answers={answers}
            resolveQuestionMutation={resolveQuestionMutation}
            requestLeave={requestLeave}
            onClose={onClose}
            onOpenInbox={onOpenInbox}
          />
        ) : null}

        {/* Child Tickets */}
        {(activeTab === "children" ||
          (activeTab === "overview" &&
            detail.child_tickets.length > 0)) ? (
          <TicketChildTicketsSection
            detail={detail}
            requestLeave={requestLeave}
            onSelectTicket={onSelectTicket}
          />
        ) : null}
      </div>
    </div>
  );
}
