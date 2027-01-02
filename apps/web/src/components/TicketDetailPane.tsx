import { useRef, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { useRouter } from "@tanstack/react-router";
import { useWorkspaceApi } from "../api/workspace";
import { DiscardEditsDialog } from "../features/ticket/DiscardEditsDialog";
import { NavigationHold } from "../features/ticket/NavigationHold";
import { TicketActivityTabs } from "../features/ticket/TicketActivityTabs";
import { TicketDetailAlerts } from "../features/ticket/TicketDetailAlerts";
import { TicketDetailHead } from "../features/ticket/TicketDetailHead";
import type { TicketDetailTab } from "../features/ticket/ticketDetailTab";
import { TicketDocFields } from "../features/ticket/TicketDocFields";
import { TicketPropertiesSidebar } from "../features/ticket/TicketPropertiesSidebar";
import { TicketSaveBar } from "../features/ticket/TicketSaveBar";
import { useEscapeToLeave } from "../features/ticket/useEscapeToLeave";
import { useLeaveGuard } from "../features/ticket/useLeaveGuard";
import { useLoadTicketDraft } from "../features/ticket/useLoadTicketDraft";
import { useResolveQuestionMutation } from "../features/ticket/useResolveQuestionMutation";
import { useSaveTicketDraft } from "../features/ticket/useSaveTicketDraft";
import { useTicketDraft } from "../features/ticket/useTicketDraft";
import { useTicketQuestionAnswers } from "../features/ticket/useTicketQuestionAnswers";
import { buildTrackerIssueUrl } from "../lib/format";
import type {
  OwnerAgentSummary,
  OwnerTicketSummary,
  TicketStage,
} from "../types";

export interface TicketDetailPaneProps {
  ticketId: string | null;
  agents: OwnerAgentSummary[];
  stageError?: string | null;
  modalOpen?: boolean;
  onClose: () => void;
  onSelectTicket: (ticketId: string) => void;
  onRequestStageChange: (
    ticket: OwnerTicketSummary,
    targetStage: TicketStage,
  ) => void;
  onRequestStop: (ticket: OwnerTicketSummary) => void;
  onResumeTicket?: (ticket: OwnerTicketSummary) => void;
  resumePending?: boolean;
  onOpenInbox?: () => void;
}

export function TicketDetailPane({
  ticketId,
  agents,
  stageError,
  modalOpen = false,
  onClose,
  onSelectTicket,
  onRequestStageChange,
  onRequestStop,
  onResumeTicket,
  resumePending = false,
  onOpenInbox,
}: TicketDetailPaneProps) {
  const api = useWorkspaceApi();
  const hasRouter = Boolean(useRouter({ warn: false }));
  const [focusMode, setFocusMode] = useState(false);
  const [activeTab, setActiveTab] = useState<TicketDetailTab>("overview");
  const answers = useTicketQuestionAnswers();
  const draft = useTicketDraft(ticketId);
  const { isDirty } = draft;
  const paneRef = useRef<HTMLElement>(null);

  const detailQuery = useQuery({
    queryKey: ["ticket-detail", ticketId],
    queryFn: ({ signal }) => api.getTicketDetail(ticketId ?? "", undefined, signal),
    enabled: Boolean(ticketId),
    refetchInterval: 20_000,
    refetchIntervalInBackground: false,
    retry: false,
  });

  const detail = detailQuery.data;
  const ticket = detail?.ticket;

  // The order of these hooks is the order in which their effects run and subscribe.
  const {
    isAskingToLeave,
    requestLeave,
    keepEditing,
    discardEdits,
    askBeforeNavigating,
  } = useLeaveGuard({ ticketId, draft });
  useLoadTicketDraft({ ticketId, ticket, draft, answers, setActiveTab });
  useEscapeToLeave({ ticketId, modalOpen, onClose, paneRef, requestLeave });
  const { isSavingActiveTicket, handleSave } = useSaveTicketDraft({
    ticketId,
    ticket,
    draft,
  });
  const resolveQuestionMutation = useResolveQuestionMutation(answers);

  if (!ticketId) {
    return null;
  }

  const displayKey = ticket?.linear_issue_id ?? ticketId;
  const trackerIssueUrl = buildTrackerIssueUrl(ticket?.linear_issue_id);

  return (
    <>
      <div
        className="detail-backdrop"
        aria-hidden="true"
        onClick={() => requestLeave(onClose)}
      />
      <aside
        ref={paneRef}
        data-escape-surface
        className={`detail-pane${focusMode ? " focus-mode" : ""}`}
        aria-label="Ticket detail pane"
      >
        <TicketDetailHead
          ticket={ticket}
          detail={detail}
          displayKey={displayKey}
          trackerIssueUrl={trackerIssueUrl}
          focusMode={focusMode}
          resumePending={resumePending}
          onRequestStop={onRequestStop}
          onResumeTicket={onResumeTicket}
          onToggleFocusMode={() => setFocusMode((f) => !f)}
          onRequestClose={() => requestLeave(onClose)}
        />

        {detailQuery.isLoading && !detail ? (
          <div className="detail-loading-state">
            <div className="detail-skeleton-title" />
            <div className="detail-skeleton-line" />
            <div className="detail-skeleton-line short" />
            <span className="dash-muted">Loading ticket details...</span>
          </div>
        ) : !detail || !ticket ? (
          <div className="detail-loading-state">
            <div className="offline-banner" role="alert">
              <span>Unable to load ticket details.</span>
              <button
                type="button"
                className="btn btn-sm"
                onClick={() => void detailQuery.refetch()}
              >
                Retry
              </button>
            </div>
          </div>
        ) : (
          <form className="detail-form-shell" onSubmit={handleSave}>
            <div className="detail-columns">
              {/* Left Document Column */}
              <div className="detail-main">
                <TicketDetailAlerts
                  ticket={ticket}
                  detail={detail}
                  isRefreshError={detailQuery.isError}
                  stageError={stageError}
                  saveError={draft.saveError}
                  onRetry={() => void detailQuery.refetch()}
                  onRequestStageChange={onRequestStageChange}
                />

                <TicketDocFields draft={draft} />

                {/* Structured Activity & Context Tabs */}
                <TicketActivityTabs
                  ticket={ticket}
                  detail={detail}
                  activeTab={activeTab}
                  setActiveTab={setActiveTab}
                  answers={answers}
                  resolveQuestionMutation={resolveQuestionMutation}
                  requestLeave={requestLeave}
                  onClose={onClose}
                  onSelectTicket={onSelectTicket}
                  onOpenInbox={onOpenInbox}
                />
              </div>

              {/* Right Properties Sidebar */}
              <TicketPropertiesSidebar
                ticket={ticket}
                agents={agents}
                displayKey={displayKey}
                trackerIssueUrl={trackerIssueUrl}
                draft={draft}
                onRequestStageChange={onRequestStageChange}
              />
            </div>

            {/* Sticky Footer Save Bar */}
            <TicketSaveBar
              ticket={ticket}
              draft={draft}
              isSavingActiveTicket={isSavingActiveTicket}
            />
          </form>
        )}
      </aside>
      {isDirty && hasRouter ? (
        <NavigationHold askBeforeNavigating={askBeforeNavigating} />
      ) : null}
      {isAskingToLeave ? (
        <DiscardEditsDialog
          displayKey={displayKey}
          keepEditing={keepEditing}
          discardEdits={discardEdits}
        />
      ) : null}
    </>
  );
}
