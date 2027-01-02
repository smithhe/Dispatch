import { type FormEvent, useEffect, useRef, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useBlocker, useRouter } from "@tanstack/react-router";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import { isComposingKey, isEscapeClaimedElsewhere } from "../lib/escapeKey";
import {
  buildTrackerIssueUrl,
  formatAgentInitials,
  formatOutcomeLabel,
  formatRelativeTime,
  formatRuntimeLabel,
  formatStageLabel,
  outcomePillClass,
  resolveProductName,
  stagePillClass,
} from "../lib/format";
import {
  BOARD_COLUMNS,
  type OwnerAgentSummary,
  type OwnerTicketDetailResponse,
  type OwnerTicketSummary,
  type TicketStage,
  type UpdateTicketRequest,
} from "../types";
import { ModalLayer } from "./ModalLayer";

const CUSTOM_ANSWER_OPTION = "__custom_answer__";

/** The fields of a ticket that are edited here and saved together. */
interface TicketDraft {
  title: string;
  description: string;
  assignedAgentId: string;
}

function draftOf(ticket: OwnerTicketSummary): TicketDraft {
  return {
    title: ticket.title,
    description: ticket.description,
    assignedAgentId: ticket.assigned_agent_id ?? "",
  };
}

function isSameDraft(a: TicketDraft, b: TicketDraft): boolean {
  return (
    a.title === b.title &&
    a.description === b.description &&
    a.assignedAgentId === b.assignedAgentId
  );
}

/** Something that would close the pane or show another ticket, held until the owner decides. */
interface PendingLeave {
  leave: () => void;
  stay?: () => void;
}

/**
 * Holds navigation while the owner decides. Search results, sidebar links, and the
 * browser's Back button leave a ticket without asking the pane.
 */
function NavigationHold({
  askBeforeNavigating,
}: {
  askBeforeNavigating: (nextTicketId: unknown) => boolean | Promise<boolean>;
}) {
  useBlocker({
    enableBeforeUnload: false,
    shouldBlockFn: ({ current, next }) =>
      askBeforeNavigating(
        next.pathname === current.pathname
          ? (next.search as { ticket?: unknown }).ticket
          : undefined,
      ),
  });
  return null;
}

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
  const queryClient = useQueryClient();
  const hasRouter = Boolean(useRouter({ warn: false }));
  const [focusMode, setFocusMode] = useState(false);
  const [activeTab, setActiveTab] = useState<
    "overview" | "runs" | "reviews" | "questions" | "children"
  >("overview");
  const [selectedOptionsByQuestion, setSelectedOptionsByQuestion] = useState<
    Record<string, string>
  >({});
  const [answerNotesByQuestion, setAnswerNotesByQuestion] = useState<
    Record<string, string>
  >({});
  const [questionErrorById, setQuestionErrorById] = useState<
    Record<string, string | null>
  >({});
  const [pendingQuestionCounts, setPendingQuestionCounts] = useState<
    Record<string, number>
  >({});
  const [titleDraft, setTitleDraft] = useState("");
  const [descDraft, setDescDraft] = useState("");
  const [agentDraft, setAgentDraft] = useState("");
  const [isDirty, setIsDirty] = useState(false);
  const [saveMessage, setSaveMessage] = useState<string | null>(null);
  const [saveError, setSaveError] = useState<string | null>(null);
  const [pendingSavesByTicket, setPendingSavesByTicket] = useState<
    Record<string, number>
  >({});
  const loadedTicketIdRef = useRef<string | null>(null);
  const activeTicketIdRef = useRef<string | null>(ticketId);
  const editRevisionRef = useRef(0);
  const isDirtyRef = useRef(false);
  const inFlightTicketIdsRef = useRef<Set<string>>(new Set());
  const pendingDraftsByTicketRef = useRef<
    Record<string, TicketDraft & { editRevision: number }>
  >({});
  const failedSaveByTicketRef = useRef<
    Record<string, { error: string; draft: TicketDraft }>
  >({});
  // What the fields are compared with: the ticket as it was loaded or last sent to be saved.
  const savedDraftRef = useRef<TicketDraft | null>(null);
  const paneRef = useRef<HTMLElement>(null);
  // The ref decides who answers the question, the state shows it. Between two renders the
  // state would hand the same question to a second click.
  const pendingLeaveRef = useRef<PendingLeave | null>(null);
  const [isAskingToLeave, setIsAskingToLeave] = useState(false);
  activeTicketIdRef.current = ticketId;

  function setDirtyState(next: boolean) {
    isDirtyRef.current = next;
    setIsDirty(next);
  }

  function showDraft(draft: TicketDraft) {
    setTitleDraft(draft.title);
    setDescDraft(draft.description);
    setAgentDraft(draft.assignedAgentId);
  }

  function showTicket(shown: OwnerTicketSummary) {
    const draft = draftOf(shown);
    savedDraftRef.current = draft;
    showDraft(draft);
  }

  function editDraft(change: Partial<TicketDraft>) {
    const next = {
      title: titleDraft,
      description: descDraft,
      assignedAgentId: agentDraft,
      ...change,
    };
    editRevisionRef.current += 1;
    showDraft(next);
    setDirtyState(
      !savedDraftRef.current || !isSameDraft(next, savedDraftRef.current),
    );
    setSaveMessage(null);
    setSaveError(null);
  }

  /** Edits that leaving would lose. Those being saved are not: a failed save restores them. */
  function hasUnsavedEdits(): boolean {
    const saving = ticketId
      ? pendingDraftsByTicketRef.current[ticketId]
      : undefined;
    return (
      isDirtyRef.current && saving?.editRevision !== editRevisionRef.current
    );
  }

  /** Takes the question down and carries out its answer, if nothing has answered it yet. */
  function settlePendingLeave(answer: keyof PendingLeave) {
    const settled = pendingLeaveRef.current;
    pendingLeaveRef.current = null;
    setIsAskingToLeave(false);
    settled?.[answer]?.();
  }

  /** Asks about `next`. What was asked about before stays, or its navigation would hang. */
  function replacePendingLeave(next: PendingLeave) {
    settlePendingLeave("stay");
    pendingLeaveRef.current = next;
    setIsAskingToLeave(true);
  }

  /** Runs `leave` at once, or asks first when it would discard edits. */
  function requestLeave(leave: () => void) {
    if (!hasUnsavedEdits()) {
      leave();
      return;
    }
    replacePendingLeave({ leave });
  }

  function keepEditing() {
    settlePendingLeave("stay");
  }

  function discardEdits() {
    if (!pendingLeaveRef.current) return;
    setDirtyState(false);
    setSaveMessage(null);
    setSaveError(null);
    settlePendingLeave("leave");
  }

  /** Resolves to whether a navigation that would leave the ticket is to be blocked. */
  function askBeforeNavigating(nextTicketId: unknown): boolean | Promise<boolean> {
    if (nextTicketId === ticketId || !hasUnsavedEdits()) return false;
    return new Promise((resolve) => {
      replacePendingLeave({
        leave: () => resolve(false),
        stay: () => resolve(true),
      });
    });
  }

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

  // The question is about the edits to this ticket. Once another one is shown, or the pane is
  // gone, there is nothing left to ask, and a navigation must not wait for the answer.
  useEffect(() => () => settlePendingLeave("stay"), [ticketId]);

  useEffect(() => {
    if (!ticketId) {
      loadedTicketIdRef.current = null;
      editRevisionRef.current += 1;
      setDirtyState(false);
      setSaveMessage(null);
      setSaveError(null);
      return;
    }
    if (loadedTicketIdRef.current !== ticketId) {
      if (!ticket || ticket.id !== ticketId) {
        loadedTicketIdRef.current = null;
        editRevisionRef.current += 1;
        setDirtyState(false);
        setSaveMessage(null);
        setSaveError(null);
        return;
      }
      loadedTicketIdRef.current = ticket.id;
      setActiveTab("overview");
      setSelectedOptionsByQuestion({});
      setAnswerNotesByQuestion({});
      setQuestionErrorById({});
      const pendingDraft = pendingDraftsByTicketRef.current[ticket.id];
      const failedSave = failedSaveByTicketRef.current[ticket.id];
      if (pendingDraft) {
        editRevisionRef.current = pendingDraft.editRevision;
        savedDraftRef.current = pendingDraft;
        showDraft(pendingDraft);
        setDirtyState(false);
        setSaveMessage(null);
        setSaveError(null);
      } else if (failedSave) {
        delete failedSaveByTicketRef.current[ticket.id];
        editRevisionRef.current += 1;
        savedDraftRef.current = draftOf(ticket);
        showDraft(failedSave.draft);
        setDirtyState(true);
        setSaveMessage(null);
        setSaveError(failedSave.error);
      } else {
        editRevisionRef.current += 1;
        showTicket(ticket);
        setDirtyState(false);
        setSaveMessage(null);
        setSaveError(null);
      }
    } else if (ticket && ticket.id === ticketId && !isDirty) {
      if (!pendingDraftsByTicketRef.current[ticket.id]) {
        showTicket(ticket);
      }
    }
  }, [ticketId, ticket, isDirty]);

  useEffect(() => {
    if (!ticketId || modalOpen) return;
    function onKeyDown(e: KeyboardEvent) {
      if (
        e.key !== "Escape" ||
        isEscapeClaimedElsewhere(e, paneRef.current)
      ) {
        return;
      }
      e.preventDefault();
      requestLeave(onClose);
    }
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [ticketId, modalOpen, onClose]);

  const patchMutation = useMutation({
    mutationFn: (vars: {
      ticketId: string;
      body: UpdateTicketRequest;
      editRevision: number;
    }) => api.updateTicket(vars.ticketId, vars.body),
    onMutate: (vars) => {
      setPendingSavesByTicket((prev) => ({
        ...prev,
        [vars.ticketId]: (prev[vars.ticketId] ?? 0) + 1,
      }));
    },
    onSuccess: (updated, vars) => {
      delete pendingDraftsByTicketRef.current[vars.ticketId];
      delete failedSaveByTicketRef.current[vars.ticketId];
      queryClient.setQueryData<OwnerTicketDetailResponse>(
        ["ticket-detail", vars.ticketId],
        (prev) => (prev ? { ...prev, ticket: updated } : prev),
      );
      void queryClient.invalidateQueries({ queryKey: ["tickets"] });
      void queryClient.invalidateQueries({
        queryKey: ["ticket-detail", vars.ticketId],
      });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });

      if (
        activeTicketIdRef.current !== vars.ticketId ||
        loadedTicketIdRef.current !== vars.ticketId
      ) {
        return;
      }
      savedDraftRef.current = draftOf(updated);
      if (
        editRevisionRef.current === vars.editRevision ||
        !isDirtyRef.current
      ) {
        setDirtyState(false);
        setSaveError(null);
        setSaveMessage("Saved changes.");
      } else {
        setSaveError(null);
        setSaveMessage("Saved previous changes — unsaved edits remain.");
      }
    },
    onError: (err, vars) => {
      const message =
        err instanceof ApiError ? err.message : "Failed to update ticket.";
      const pendingDraft = pendingDraftsByTicketRef.current[vars.ticketId];
      delete pendingDraftsByTicketRef.current[vars.ticketId];
      if (
        activeTicketIdRef.current !== vars.ticketId ||
        loadedTicketIdRef.current !== vars.ticketId
      ) {
        failedSaveByTicketRef.current[vars.ticketId] = {
          error: message,
          draft: pendingDraft
            ? {
                title: pendingDraft.title,
                description: pendingDraft.description,
                assignedAgentId: pendingDraft.assignedAgentId,
              }
            : {
                title: vars.body.title ?? "",
                description: vars.body.description ?? "",
                assignedAgentId: vars.body.assigned_agent_id ?? "",
              },
        };
        return;
      }
      const saved = queryClient.getQueryData<OwnerTicketDetailResponse>([
        "ticket-detail",
        vars.ticketId,
      ])?.ticket;
      savedDraftRef.current = saved ? draftOf(saved) : null;
      setDirtyState(true);
      setSaveMessage(null);
      setSaveError(message);
    },
    onSettled: (_data, _err, vars) => {
      inFlightTicketIdsRef.current.delete(vars.ticketId);
      setPendingSavesByTicket((prev) => {
        const nextCount = (prev[vars.ticketId] ?? 1) - 1;
        if (nextCount <= 0) {
          const next = { ...prev };
          delete next[vars.ticketId];
          return next;
        }
        return { ...prev, [vars.ticketId]: nextCount };
      });
    },
  });

  const resolveQuestionMutation = useMutation({
    mutationFn: (vars: {
      ticketId: string;
      questionId: string;
      cardId: string;
      selectedOption?: string;
      note?: string;
    }) =>
      api.resolveInboxCard(vars.cardId, {
        action: vars.selectedOption ? "choose_alternative" : "accept",
        selected_option: vars.selectedOption,
        note: vars.note,
      }),
    onMutate: (vars) => {
      setQuestionErrorById((prev) => ({ ...prev, [vars.questionId]: null }));
      setPendingQuestionCounts((prev) => ({
        ...prev,
        [vars.questionId]: (prev[vars.questionId] ?? 0) + 1,
      }));
    },
    onSuccess: (_res, vars) => {
      setSelectedOptionsByQuestion((prev) => {
        const next = { ...prev };
        delete next[vars.questionId];
        return next;
      });
      setAnswerNotesByQuestion((prev) => {
        const next = { ...prev };
        delete next[vars.questionId];
        return next;
      });
      setQuestionErrorById((prev) => ({ ...prev, [vars.questionId]: null }));
      void queryClient.invalidateQueries({
        queryKey: ["ticket-detail", vars.ticketId],
      });
      void queryClient.invalidateQueries({ queryKey: ["tickets"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
      void queryClient.invalidateQueries({ queryKey: ["inbox"] });
    },
    onError: (err, vars) => {
      setQuestionErrorById((prev) => ({
        ...prev,
        [vars.questionId]:
          err instanceof ApiError
            ? err.message
            : "Failed to submit answer for this question.",
      }));
    },
    onSettled: (_data, _err, vars) => {
      setPendingQuestionCounts((prev) => {
        const nextCount = (prev[vars.questionId] ?? 1) - 1;
        if (nextCount <= 0) {
          const next = { ...prev };
          delete next[vars.questionId];
          return next;
        }
        return { ...prev, [vars.questionId]: nextCount };
      });
    },
  });

  if (!ticketId) {
    return null;
  }

  const isSavingActiveTicket = Boolean(
    ticket && (pendingSavesByTicket[ticket.id] ?? 0) > 0,
  );

  function handleSave(event: FormEvent) {
    event.preventDefault();
    if (
      !ticket ||
      ticket.id !== ticketId ||
      isSavingActiveTicket ||
      inFlightTicketIdsRef.current.has(ticket.id)
    ) {
      return;
    }
    const trimmedTitle = titleDraft.trim();
    if (!trimmedTitle) {
      setSaveError("Title must not be empty.");
      return;
    }
    const clearAssigned = !agentDraft && Boolean(ticket.assigned_agent_id);
    const editRevision = editRevisionRef.current;
    inFlightTicketIdsRef.current.add(ticket.id);
    const sentDraft = {
      title: trimmedTitle,
      description: descDraft,
      assignedAgentId: agentDraft,
    };
    pendingDraftsByTicketRef.current[ticket.id] = { ...sentDraft, editRevision };
    savedDraftRef.current = sentDraft;
    delete failedSaveByTicketRef.current[ticket.id];
    patchMutation.mutate({
      ticketId: ticket.id,
      editRevision,
      body: {
        title: trimmedTitle,
        description: descDraft,
        assigned_agent_id: agentDraft || undefined,
        clear_assigned_agent: clearAssigned,
      },
    });
  }

  const displayKey = ticket?.linear_issue_id ?? ticketId;
  const trackerIssueUrl = buildTrackerIssueUrl(ticket?.linear_issue_id);
  const selectedAgentObj = agents.find((a) => a.id === agentDraft);
  const hasAnyActivity = Boolean(
    detail &&
      (detail.executions.length > 0 ||
        detail.review_gates.length > 0 ||
        detail.pending_questions.length > 0 ||
        detail.child_tickets.length > 0),
  );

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
        <div className="detail-head">
          <div className="detail-breadcrumb">
            {ticket ? (
              <>
                <span className="detail-project-crumb">
                  {resolveProductName(ticket.product_id, ticket.product_name)}
                </span>
                <span className="detail-crumb-sep" aria-hidden="true">
                  /
                </span>
              </>
            ) : null}
            {trackerIssueUrl ? (
              <a
                href={trackerIssueUrl}
                target="_blank"
                rel="noopener noreferrer"
                className="detail-key-crumb detail-ref-link"
                title={`Open ${displayKey} in Linear`}
              >
                <span>{displayKey}</span>
                <svg
                  width="11"
                  height="11"
                  viewBox="0 0 16 16"
                  fill="none"
                  aria-hidden="true"
                >
                  <path
                    d="M6.25 3.5H3.5a1 1 0 0 0-1 1v8a1 1 0 0 0 1 1h8a1 1 0 0 0 1-1V9.75M9.25 2.5h4.25v4.25M13.5 2.5 7.5 8.5"
                    stroke="currentColor"
                    strokeWidth="1.45"
                    strokeLinecap="round"
                    strokeLinejoin="round"
                  />
                </svg>
              </a>
            ) : (
              <span className="detail-key-crumb">{displayKey}</span>
            )}
            {ticket ? (
              <span className={stagePillClass(ticket.stage)}>
                {formatStageLabel(ticket.stage)}
              </span>
            ) : null}
            {ticket?.stopped ? (
              <span className="pill pill-stopped">Stopped</span>
            ) : null}
          </div>

          <div className="detail-head-actions">
            {ticket ? (() => {
              const directTicketStop =
                detail?.stop_controls.find(
                  (stop) =>
                    stop.scope === "ticket" && stop.target_id === ticket.id,
                ) ?? null;
              const inheritedStop = !directTicketStop
                ? (detail?.stop_controls.find(
                    (stop) =>
                      stop.scope !== "ticket" || stop.target_id !== ticket.id,
                  ) ?? null)
                : null;
              if (directTicketStop && onResumeTicket) {
                return (
                  <button
                    type="button"
                    className="proj-resume-btn"
                    disabled={resumePending}
                    onClick={() => onResumeTicket(ticket)}
                  >
                    {resumePending ? "Resuming..." : "Resume Ticket"}
                  </button>
                );
              }
              if (ticket.stopped || directTicketStop || inheritedStop) {
                const label =
                  inheritedStop?.scope === "project"
                    ? "Halted by project"
                    : inheritedStop?.scope === "ticket"
                      ? "Halted by parent ticket"
                      : "Ticket halted";
                return (
                  <span
                    className="pill pill-stopped"
                    title={
                      inheritedStop?.reason ??
                      directTicketStop?.reason ??
                      "Resume the owning project or parent ticket to clear this halt."
                    }
                  >
                    {label}
                  </span>
                );
              }
              return (
                <button
                  type="button"
                  className="btn btn-sm btn-danger"
                  onClick={() => onRequestStop(ticket)}
                >
                  Halt Ticket
                </button>
              );
            })() : null}
            <button
              type="button"
              className="btn btn-sm btn-ghost detail-icon-btn"
              title={focusMode ? "Compact view" : "Expand view"}
              aria-label={focusMode ? "Compact view" : "Expand view"}
              onClick={() => setFocusMode((f) => !f)}
            >
              {focusMode ? (
                <svg width="14" height="14" viewBox="0 0 16 16" fill="none" aria-hidden="true">
                  <path
                    d="M6.25 2.75v3.5h-3.5M9.75 13.25v-3.5h3.5M9.75 2.75v3.5h3.5M6.25 13.25v-3.5h-3.5"
                    stroke="currentColor"
                    strokeWidth="1.4"
                    strokeLinecap="round"
                    strokeLinejoin="round"
                  />
                </svg>
              ) : (
                <svg width="14" height="14" viewBox="0 0 16 16" fill="none" aria-hidden="true">
                  <path
                    d="M10 2.75h3.25V6M6 13.25H2.75V10M13.25 10v3.25H10M2.75 6V2.75H6"
                    stroke="currentColor"
                    strokeWidth="1.4"
                    strokeLinecap="round"
                    strokeLinejoin="round"
                  />
                </svg>
              )}
            </button>
            <button
              type="button"
              className="btn btn-sm btn-ghost detail-icon-btn"
              aria-label="Close"
              title="Close (Esc)"
              onClick={() => requestLeave(onClose)}
            >
              <svg width="14" height="14" viewBox="0 0 16 16" fill="none" aria-hidden="true">
                <path
                  d="M4 4l8 8M12 4l-8 8"
                  stroke="currentColor"
                  strokeWidth="1.5"
                  strokeLinecap="round"
                />
              </svg>
            </button>
          </div>
        </div>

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
                {detailQuery.isError ? (
                  <div className="offline-banner" role="status">
                    <span>
                      Background refresh failed — showing last loaded ticket
                      details.
                    </span>
                    <button
                      type="button"
                      className="btn btn-sm"
                      onClick={() => void detailQuery.refetch()}
                    >
                      Retry
                    </button>
                  </div>
                ) : null}

                {stageError ? (
                  <div className="form-error" role="alert">
                    {stageError}
                  </div>
                ) : null}

                {saveError ? (
                  <div className="form-error" role="alert">
                    {saveError}
                  </div>
                ) : null}

                {/* Active Stop Controls */}
                {detail.stop_controls.length > 0 ? (
                  <section className="detail-alert-card tone-danger">
                    <div className="detail-alert-head">
                      <span className="pill pill-stopped">
                        Active Stop Control
                        {detail.stop_controls.length > 1 ? "s" : ""}
                      </span>
                    </div>
                    {detail.stop_controls.map((stop, idx) => (
                      <div
                        key={`${stop.scope}-${stop.target_id}-${idx}`}
                        className="detail-stop-row"
                      >
                        <strong>
                          {stop.scope === "project" ? "Project Stop" : "Ticket Stop"}:
                        </strong>{" "}
                        <span>{stop.reason}</span>
                      </div>
                    ))}
                  </section>
                ) : null}

                {/* Highlighted Blocker Callout */}
                {ticket.blocker ? (
                  <section className="blocker-box detail-blocker-banner" aria-label="Blocker details">
                    <div className="toolbar-row">
                      <span className="blocker-key">Blocked</span>
                      <button
                        type="button"
                        className="btn btn-sm btn-warning"
                        onClick={() =>
                          onRequestStageChange(
                            ticket,
                            ticket.blocker!.prior_stage,
                          )
                        }
                      >
                        Restore {formatStageLabel(ticket.blocker.prior_stage)}
                      </button>
                    </div>
                    <div className="blocker-row">
                      <span className="blocker-key">Reason</span>
                      <span className="blocker-val">{ticket.blocker.reason}</span>
                    </div>
                    <div className="blocker-row">
                      <span className="blocker-key">Owner</span>
                      <span className="blocker-val">{ticket.blocker.owner}</span>
                    </div>
                    <div className="blocker-row">
                      <span className="blocker-key">Next</span>
                      <span className="blocker-val">
                        {ticket.blocker.next_action}
                      </span>
                    </div>
                  </section>
                ) : null}

                {/* Document-Style Inline Title */}
                <div className="detail-doc-field">
                  <label htmlFor="detail-title" className="sr-only">
                    Title
                  </label>
                  <input
                    id="detail-title"
                    className="detail-title-input"
                    type="text"
                    placeholder="Ticket title"
                    value={titleDraft}
                    onChange={(e) => editDraft({ title: e.target.value })}
                  />
                </div>

                {/* Clean Description Editor */}
                <div className="detail-doc-field">
                  <label htmlFor="detail-description" className="detail-field-label">
                    Description
                  </label>
                  <textarea
                    id="detail-description"
                    className="field-textarea detail-desc-input"
                    placeholder="Add context, acceptance criteria, or technical notes..."
                    rows={4}
                    value={descDraft}
                    onChange={(e) =>
                      editDraft({ description: e.target.value })
                    }
                  />
                </div>

                {/* Structured Activity & Context Tabs */}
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
                      <section className="detail-sub-group">
                        <h3 className="detail-section-title">
                          Execution Runs ({detail.executions.length})
                        </h3>
                        {detail.executions.length === 0 ? (
                          <div className="detail-empty-hint">
                            No execution runs recorded for this ticket.
                          </div>
                        ) : (
                          <div className="detail-card-list">
                            {detail.executions.map((run) => (
                              <div
                                key={run.execution_id}
                                className="detail-item-card"
                              >
                                <div className="detail-item-top">
                                  <span className="ticket-assignee">
                                    <span
                                      className="ticket-agent-monogram"
                                      aria-hidden="true"
                                    >
                                      {formatAgentInitials(run.agent_name)}
                                    </span>
                                    <strong className="detail-item-title">
                                      {run.agent_name}
                                    </strong>
                                    <span className="dash-run-runtime-badge">
                                      {formatRuntimeLabel(run.runtime)}
                                    </span>
                                  </span>
                                  <span className={outcomePillClass(run.outcome)}>
                                    {formatOutcomeLabel(run.outcome)}
                                  </span>
                                </div>
                                <div className="detail-item-meta">
                                  Started {formatRelativeTime(run.started_at)}
                                </div>
                                {run.hold_reason ? (
                                  <div className="detail-hold-note">
                                    {run.hold_reason}
                                  </div>
                                ) : null}
                              </div>
                            ))}
                          </div>
                        )}
                      </section>
                    ) : null}

                    {/* Review Gates */}
                    {(activeTab === "reviews" ||
                      (activeTab === "overview" &&
                        detail.review_gates.length > 0)) ? (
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
                    ) : null}

                    {/* Clarification Questions */}
                    {(activeTab === "questions" ||
                      (activeTab === "overview" &&
                        detail.pending_questions.length > 0)) ? (
                      <section className="detail-sub-group">
                        <h3 className="detail-section-title">
                          Clarification Questions (
                          {detail.pending_questions.length})
                        </h3>
                        {detail.pending_questions.length === 0 ? (
                          <div className="detail-empty-hint">
                            No questions linked to this ticket.
                          </div>
                        ) : (
                          <div className="detail-card-list">
                            {detail.pending_questions.map((q) => {
                              const canResolveInline =
                                q.status === "pending" &&
                                Boolean(q.decision_card_id);
                              const chosenOption =
                                selectedOptionsByQuestion[q.id] ?? "";
                              const isCustomSelected =
                                q.options.length === 0 ||
                                chosenOption === CUSTOM_ANSWER_OPTION;
                              const noteText =
                                answerNotesByQuestion[q.id] ?? "";
                              const qError = questionErrorById[q.id] ?? null;
                              const isSubmittingThis =
                                (pendingQuestionCounts[q.id] ?? 0) > 0;
                              const canSubmitAnswer = isCustomSelected
                                ? noteText.trim().length > 0
                                : Boolean(chosenOption);

                              return (
                                <div key={q.id} className="detail-item-card">
                                  <div className="detail-item-top">
                                    <strong className="detail-item-title">
                                      {q.question}
                                    </strong>
                                    <span
                                      className={
                                        q.status === "pending"
                                          ? "pill pill-blocked"
                                          : "pill pill-done"
                                      }
                                    >
                                      {q.status === "pending"
                                        ? "Pending"
                                        : "Answered"}
                                    </span>
                                  </div>

                                  {canResolveInline ? (
                                    <div className="detail-question-actions">
                                      {q.options.length > 0 ? (
                                        <div
                                          className="detail-option-list"
                                          role="radiogroup"
                                          aria-label={`Answer options for ${q.question}`}
                                        >
                                          {q.options.map((opt) => {
                                            const isSelected =
                                              chosenOption === opt;
                                            return (
                                              <button
                                                key={opt}
                                                type="button"
                                                role="radio"
                                                aria-checked={isSelected}
                                                className={`detail-option-btn${isSelected ? " selected" : ""}`}
                                                disabled={isSubmittingThis}
                                                onClick={() => {
                                                  setSelectedOptionsByQuestion(
                                                    (prev) => ({
                                                      ...prev,
                                                      [q.id]: opt,
                                                    }),
                                                  );
                                                  setQuestionErrorById(
                                                    (prev) => ({
                                                      ...prev,
                                                      [q.id]: null,
                                                    }),
                                                  );
                                                }}
                                              >
                                                <span
                                                  className="detail-option-radio"
                                                  aria-hidden="true"
                                                />
                                                <span>{opt}</span>
                                              </button>
                                            );
                                          })}
                                          <button
                                            type="button"
                                            role="radio"
                                            aria-checked={
                                              chosenOption ===
                                              CUSTOM_ANSWER_OPTION
                                            }
                                            className={`detail-option-btn${chosenOption === CUSTOM_ANSWER_OPTION ? " selected" : ""}`}
                                            disabled={isSubmittingThis}
                                            onClick={() => {
                                              setSelectedOptionsByQuestion(
                                                (prev) => ({
                                                  ...prev,
                                                  [q.id]: CUSTOM_ANSWER_OPTION,
                                                }),
                                              );
                                              setQuestionErrorById((prev) => ({
                                                ...prev,
                                                [q.id]: null,
                                              }));
                                            }}
                                          >
                                            <span
                                              className="detail-option-radio"
                                              aria-hidden="true"
                                            />
                                            <span>Custom answer...</span>
                                          </button>
                                        </div>
                                      ) : null}

                                      {q.options.length === 0 || chosenOption ? (
                                        <div className="detail-answer-bar">
                                          <input
                                            type="text"
                                            className="field-input detail-answer-note"
                                            aria-label={
                                              isCustomSelected
                                                ? `Custom answer for ${q.question}`
                                                : `Note for ${q.question}`
                                            }
                                            placeholder={
                                              isCustomSelected
                                                ? "Type your custom answer..."
                                                : "Optional note..."
                                            }
                                            value={noteText}
                                            disabled={isSubmittingThis}
                                            autoFocus={
                                              chosenOption ===
                                              CUSTOM_ANSWER_OPTION
                                            }
                                            onChange={(e) =>
                                              setAnswerNotesByQuestion(
                                                (prev) => ({
                                                  ...prev,
                                                  [q.id]: e.target.value,
                                                }),
                                              )
                                            }
                                            onKeyDown={(e) => {
                                              if (
                                                e.key === "Enter" &&
                                                !isComposingKey(e.nativeEvent)
                                              ) {
                                                e.preventDefault();
                                                if (
                                                  !isSubmittingThis &&
                                                  canSubmitAnswer &&
                                                  q.decision_card_id
                                                ) {
                                                  resolveQuestionMutation.mutate(
                                                    {
                                                      ticketId: ticket.id,
                                                      questionId: q.id,
                                                      cardId:
                                                        q.decision_card_id,
                                                      selectedOption:
                                                        isCustomSelected
                                                          ? undefined
                                                          : chosenOption,
                                                      note:
                                                        noteText.trim() ||
                                                        undefined,
                                                    },
                                                  );
                                                }
                                              }
                                            }}
                                          />
                                          <button
                                            type="button"
                                            className="btn btn-primary detail-answer-submit"
                                            disabled={
                                              isSubmittingThis ||
                                              !canSubmitAnswer
                                            }
                                            onClick={() => {
                                              if (!q.decision_card_id) return;
                                              resolveQuestionMutation.mutate({
                                                ticketId: ticket.id,
                                                questionId: q.id,
                                                cardId: q.decision_card_id,
                                                selectedOption: isCustomSelected
                                                  ? undefined
                                                  : chosenOption,
                                                note:
                                                  noteText.trim() || undefined,
                                              });
                                            }}
                                          >
                                            {isSubmittingThis
                                              ? "Submitting..."
                                              : "Submit Answer"}
                                          </button>
                                        </div>
                                      ) : null}

                                      {qError ? (
                                        <div
                                          className="form-error"
                                          role="alert"
                                        >
                                          {qError}
                                        </div>
                                      ) : null}

                                      <div className="detail-question-foot">
                                        <span className="detail-item-meta">
                                          Select an option to answer and unblock
                                          this ticket.
                                        </span>
                                        {onOpenInbox ? (
                                          <button
                                            type="button"
                                            className="dash-text-link"
                                            onClick={() =>
                                              requestLeave(() => {
                                                onClose();
                                                onOpenInbox();
                                              })
                                            }
                                          >
                                            Open in Inbox →
                                          </button>
                                        ) : null}
                                      </div>
                                    </div>
                                  ) : (
                                    <>
                                      {q.options.length > 0 ? (
                                        <div className="pill-group">
                                          {q.options.map((opt) => (
                                            <span key={opt} className="pill">
                                              {opt}
                                            </span>
                                          ))}
                                        </div>
                                      ) : null}
                                      {q.answer ? (
                                        <div className="detail-answer-recorded">
                                          <span className="detail-answer-label">
                                            Answer:
                                          </span>{" "}
                                          <span>{q.answer}</span>
                                        </div>
                                      ) : null}
                                    </>
                                  )}
                                </div>
                              );
                            })}
                          </div>
                        )}
                      </section>
                    ) : null}

                    {/* Child Tickets */}
                    {(activeTab === "children" ||
                      (activeTab === "overview" &&
                        detail.child_tickets.length > 0)) ? (
                      <section className="detail-sub-group">
                        <h3 className="detail-section-title">
                          Sub-tickets ({detail.child_tickets.length})
                        </h3>
                        {detail.child_tickets.length === 0 ? (
                          <div className="detail-empty-hint">
                            No sub-tickets spawned.
                          </div>
                        ) : (
                          <div className="detail-card-list">
                            {detail.child_tickets.map((child) => (
                              <button
                                key={child.id}
                                type="button"
                                className="detail-child-row"
                                onClick={() =>
                                  requestLeave(() => onSelectTicket(child.id))
                                }
                              >
                                <div className="detail-child-copy">
                                  <span className="ticket-key">
                                    {child.linear_issue_id ?? child.id}
                                  </span>
                                  <span className="detail-child-title">
                                    {child.title}
                                  </span>
                                </div>
                                <div className="detail-child-right">
                                  <span className={stagePillClass(child.stage)}>
                                    {formatStageLabel(child.stage)}
                                  </span>
                                  <span
                                    className="dash-chevron"
                                    aria-hidden="true"
                                  >
                                    ›
                                  </span>
                                </div>
                              </button>
                            ))}
                          </div>
                        )}
                      </section>
                    ) : null}
                  </div>
                </div>
              </div>

              {/* Right Properties Sidebar */}
              <aside className="detail-props" aria-label="Ticket properties">
                <div className="detail-prop-group">
                  <label
                    htmlFor="detail-stage-select"
                    className="detail-prop-label"
                  >
                    Stage
                  </label>
                  <div className="detail-stage-control">
                    <span
                      className={`kanban-stage-dot stage-dot-${ticket.stage}`}
                      aria-hidden="true"
                    />
                    <select
                      id="detail-stage-select"
                      className="field-select detail-prop-select"
                      value={ticket.stage}
                      disabled={ticket.stage === "done"}
                      onChange={(e) =>
                        onRequestStageChange(
                          ticket,
                          e.target.value as TicketStage,
                        )
                      }
                    >
                      {BOARD_COLUMNS.map((col) => (
                        <option key={col.id} value={col.id}>
                          {col.label}
                        </option>
                      ))}
                    </select>
                  </div>
                </div>

                <div className="detail-prop-group">
                  <label htmlFor="detail-assignee" className="detail-prop-label">
                    Assigned Agent
                  </label>
                  <div className="detail-stage-control">
                    {selectedAgentObj ? (
                      <span
                        className="ticket-agent-monogram"
                        aria-hidden="true"
                      >
                        {formatAgentInitials(selectedAgentObj.name)}
                      </span>
                    ) : null}
                    <select
                      id="detail-assignee"
                      className="field-select detail-prop-select"
                      value={agentDraft}
                      onChange={(e) =>
                        editDraft({ assignedAgentId: e.target.value })
                      }
                    >
                      <option value="">Unassigned</option>
                      {agents.map((a) => (
                        <option key={a.id} value={a.id}>
                          {a.name} ({formatRuntimeLabel(a.runtime)})
                        </option>
                      ))}
                    </select>
                  </div>
                </div>

                <div className="detail-prop-divider" />

                <div className="detail-prop-row">
                  <span className="detail-prop-label">Product</span>
                  <span className="detail-prop-value">
                    {resolveProductName(ticket.product_id, ticket.product_name)}
                  </span>
                </div>

                <div className="detail-prop-row">
                  <span className="detail-prop-label">Project</span>
                  <span className="detail-prop-value">
                    {ticket.project_title ?? ticket.project_id}
                  </span>
                </div>

                {ticket.kind === "non_code" ? (
                  <div className="detail-prop-row">
                    <span className="detail-prop-label">Completion</span>
                    <span className="detail-prop-value">Verification only</span>
                  </div>
                ) : null}

                <div className="detail-prop-row">
                  <span className="detail-prop-label">Reference</span>
                  {trackerIssueUrl ? (
                    <a
                      href={trackerIssueUrl}
                      target="_blank"
                      rel="noopener noreferrer"
                      className="detail-prop-value mono-ref detail-ref-link"
                      title={`Open ${displayKey} in Linear (${ticket.id})`}
                    >
                      <span>{displayKey}</span>
                      <svg
                        width="11"
                        height="11"
                        viewBox="0 0 16 16"
                        fill="none"
                        aria-hidden="true"
                      >
                        <path
                          d="M6.25 3.5H3.5a1 1 0 0 0-1 1v8a1 1 0 0 0 1 1h8a1 1 0 0 0 1-1V9.75M9.25 2.5h4.25v4.25M13.5 2.5 7.5 8.5"
                          stroke="currentColor"
                          strokeWidth="1.45"
                          strokeLinecap="round"
                          strokeLinejoin="round"
                        />
                      </svg>
                    </a>
                  ) : (
                    <span
                      className="detail-prop-value mono-ref"
                      title={ticket.id}
                    >
                      {displayKey}
                    </span>
                  )}
                </div>

                <div className="detail-prop-divider" />

                <div className="detail-prop-row">
                  <span className="detail-prop-label">Created</span>
                  <span className="detail-prop-value muted">
                    {formatRelativeTime(ticket.created_at)}
                  </span>
                </div>

                <div className="detail-prop-row">
                  <span className="detail-prop-label">Updated</span>
                  <span className="detail-prop-value muted">
                    {formatRelativeTime(ticket.updated_at)}
                  </span>
                </div>
              </aside>
            </div>

            {/* Sticky Footer Save Bar */}
            <div className={`detail-footer${isDirty ? " is-dirty" : ""}`}>
              <div className="detail-footer-status">
                {saveMessage ? (
                  <span className="pill pill-done">{saveMessage}</span>
                ) : isDirty ? (
                  <span className="detail-dirty-indicator">
                    <span className="detail-dirty-dot" aria-hidden="true" />
                    Unsaved changes
                  </span>
                ) : (
                  <span className="dash-muted">
                    Updated {formatRelativeTime(ticket.updated_at)}
                  </span>
                )}
              </div>
              <div className="detail-footer-actions">
                <button
                  type="submit"
                  className={`btn detail-save-btn${isDirty ? " is-dirty" : ""}`}
                  disabled={isSavingActiveTicket}
                >
                  <svg
                    width="13"
                    height="13"
                    viewBox="0 0 16 16"
                    fill="none"
                    aria-hidden="true"
                  >
                    <path
                      d="M3.25 8.5 6.5 11.75 12.75 4.75"
                      stroke="currentColor"
                      strokeWidth="1.65"
                      strokeLinecap="round"
                      strokeLinejoin="round"
                    />
                  </svg>
                  <span>
                    {isSavingActiveTicket ? "Saving..." : "Save Changes"}
                  </span>
                </button>
              </div>
            </div>
          </form>
        )}
      </aside>
      {isDirty && hasRouter ? (
        <NavigationHold askBeforeNavigating={askBeforeNavigating} />
      ) : null}
      {isAskingToLeave ? (
        <ModalLayer
          labelledBy="discard-edits-title"
          describedBy="discard-edits-description"
          onDismiss={keepEditing}
        >
          <div className="modal-dialog">
            <div className="modal-head">
              <h2 id="discard-edits-title" className="modal-title">
                Discard unsaved changes?
              </h2>
            </div>
            <div className="modal-body">
              <p id="discard-edits-description" className="view-subtitle">
                Your edits to {displayKey} have not been saved.
              </p>
            </div>
            <div className="modal-footer">
              <button type="button" className="btn" onClick={keepEditing}>
                Keep Editing
              </button>
              <button
                type="button"
                className="btn btn-danger"
                onClick={discardEdits}
              >
                Discard
              </button>
            </div>
          </div>
        </ModalLayer>
      ) : null}
    </>
  );
}
