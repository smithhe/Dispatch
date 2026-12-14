import { type FormEvent, useEffect, useRef, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import {
  formatRelativeTime,
  formatRuntimeLabel,
  formatStageLabel,
  outcomePillClass,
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
}: TicketDetailPaneProps) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();
  const [focusMode, setFocusMode] = useState(false);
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
    Record<
      string,
      {
        title: string;
        description: string;
        assignedAgentId: string;
        editRevision: number;
      }
    >
  >({});
  const failedSaveByTicketRef = useRef<
    Record<
      string,
      {
        error: string;
        draft: {
          title: string;
          description: string;
          assignedAgentId: string;
        };
      }
    >
  >({});
  activeTicketIdRef.current = ticketId;

  function setDirtyState(next: boolean) {
    isDirtyRef.current = next;
    setIsDirty(next);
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
      const pendingDraft = pendingDraftsByTicketRef.current[ticket.id];
      const failedSave = failedSaveByTicketRef.current[ticket.id];
      if (pendingDraft) {
        editRevisionRef.current = pendingDraft.editRevision;
        setTitleDraft(pendingDraft.title);
        setDescDraft(pendingDraft.description);
        setAgentDraft(pendingDraft.assignedAgentId);
        setDirtyState(false);
        setSaveMessage(null);
        setSaveError(null);
      } else if (failedSave) {
        delete failedSaveByTicketRef.current[ticket.id];
        editRevisionRef.current += 1;
        setTitleDraft(failedSave.draft.title);
        setDescDraft(failedSave.draft.description);
        setAgentDraft(failedSave.draft.assignedAgentId);
        setDirtyState(true);
        setSaveMessage(null);
        setSaveError(failedSave.error);
      } else {
        editRevisionRef.current += 1;
        setTitleDraft(ticket.title);
        setDescDraft(ticket.description);
        setAgentDraft(ticket.assigned_agent_id ?? "");
        setDirtyState(false);
        setSaveMessage(null);
        setSaveError(null);
      }
    } else if (ticket && ticket.id === ticketId && !isDirty) {
      if (!pendingDraftsByTicketRef.current[ticket.id]) {
        setTitleDraft(ticket.title);
        setDescDraft(ticket.description);
        setAgentDraft(ticket.assigned_agent_id ?? "");
      }
    }
  }, [ticketId, ticket, isDirty]);

  useEffect(() => {
    if (!ticketId || modalOpen) return;
    function onKeyDown(e: KeyboardEvent) {
      if (e.key !== "Escape" || e.defaultPrevented) return;
      if (
        document.querySelector('[role="dialog"][aria-modal="true"]') ||
        document.getElementById("global-search-results") ||
        document.activeElement?.classList.contains("search-input")
      ) {
        return;
      }
      e.preventDefault();
      onClose();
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
    pendingDraftsByTicketRef.current[ticket.id] = {
      title: trimmedTitle,
      description: descDraft,
      assignedAgentId: agentDraft,
      editRevision,
    };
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

  return (
    <>
      <div
        className="detail-backdrop"
        aria-hidden="true"
        onClick={onClose}
      />
      <aside
        className={`detail-pane${focusMode ? " focus-mode" : ""}`}
        aria-label="Ticket detail pane"
      >
        <div className="detail-head">
          <div className="status-row">
            <span className="ticket-id">{ticketId}</span>
            {ticket ? (
              <span className={stagePillClass(ticket.stage)}>
                {formatStageLabel(ticket.stage)}
              </span>
            ) : null}
            {ticket?.stopped ? (
              <span className="pill pill-stopped">Stopped</span>
            ) : null}
          </div>

          <div className="topbar-actions">
            {ticket ? (
              <button
                type="button"
                className="btn btn-sm btn-danger"
                onClick={() => onRequestStop(ticket)}
              >
                Stop Ticket
              </button>
            ) : null}
            <button
              type="button"
              className="btn btn-sm"
              onClick={() => setFocusMode((f) => !f)}
            >
              {focusMode ? "Split View" : "Focus"}
            </button>
            <button type="button" className="btn btn-sm" onClick={onClose}>
              Close
            </button>
          </div>
        </div>

        <div className="detail-body">
          {detailQuery.isLoading && !detail ? (
            <div className="ai-note">Loading ticket details...</div>
          ) : !detail || !ticket ? (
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
          ) : (
            <>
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

              {/* Active Stop Controls */}
              {detail.stop_controls.length > 0 ? (
                <section className="detail-section">
                  <h3 className="detail-section-title">Active Stop Controls</h3>
                  {detail.stop_controls.map((stop, idx) => (
                    <div
                      key={`${stop.scope}-${stop.target_id}-${idx}`}
                      className="detail-row-card"
                    >
                      <div className="status-row">
                        <span className="pill pill-stopped">
                          {stop.scope === "goal" ? "Goal Stop" : "Ticket Stop"}
                        </span>
                        <span className="ticket-id">{stop.target_id}</span>
                      </div>
                      <span>{stop.reason}</span>
                    </div>
                  ))}
                </section>
              ) : null}

              {/* Highlighted Blocker Card */}
              {ticket.blocker ? (
                <section className="blocker-box" aria-label="Blocker details">
                  <div className="toolbar-row">
                    <span className="blocker-key">BLOCKED</span>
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
                    <span className="blocker-key">Reason:</span>
                    <span>{ticket.blocker.reason}</span>
                  </div>
                  <div className="blocker-row">
                    <span className="blocker-key">Owner:</span>
                    <span>{ticket.blocker.owner}</span>
                  </div>
                  <div className="blocker-row">
                    <span className="blocker-key">Next Action:</span>
                    <span>{ticket.blocker.next_action}</span>
                  </div>
                </section>
              ) : null}

              {/* Metadata & Editable Fields */}
              <form className="detail-section" onSubmit={handleSave}>
                <div className="toolbar-row">
                  <h3 className="detail-section-title">Ticket Details</h3>
                  <div className="status-row">
                    <label htmlFor="detail-stage-select" className="ticket-id">
                      Stage
                    </label>
                    <select
                      id="detail-stage-select"
                      className="field-select stage-select-compact"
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

                {saveError ? (
                  <div className="form-error" role="alert">
                    {saveError}
                  </div>
                ) : null}
                {saveMessage ? (
                  <div className="pill pill-done">{saveMessage}</div>
                ) : null}

                <div className="form-field">
                  <label htmlFor="detail-title">Title</label>
                  <input
                    id="detail-title"
                    className="field-input"
                    type="text"
                    value={titleDraft}
                    onChange={(e) => {
                      editRevisionRef.current += 1;
                      setTitleDraft(e.target.value);
                      setDirtyState(true);
                      setSaveMessage(null);
                      setSaveError(null);
                    }}
                  />
                </div>

                <div className="form-field">
                  <label htmlFor="detail-description">Description</label>
                  <textarea
                    id="detail-description"
                    className="field-textarea"
                    value={descDraft}
                    onChange={(e) => {
                      editRevisionRef.current += 1;
                      setDescDraft(e.target.value);
                      setDirtyState(true);
                      setSaveMessage(null);
                      setSaveError(null);
                    }}
                  />
                </div>

                <div className="detail-meta-grid">
                  <div className="detail-meta-item">
                    <span className="detail-meta-label">Project</span>
                    <span className="ticket-id">{ticket.project_id}</span>
                  </div>
                  <div className="detail-meta-item">
                    <span className="detail-meta-label">Goal</span>
                    <span>{ticket.goal_title ?? ticket.goal_id}</span>
                  </div>
                  <div className="detail-meta-item">
                    <span className="detail-meta-label">Kind</span>
                    <span>{ticket.kind === "code" ? "Code" : "Non-Code"}</span>
                  </div>
                  <div className="detail-meta-item">
                    <label
                      htmlFor="detail-assignee"
                      className="detail-meta-label"
                    >
                      Assigned Agent
                    </label>
                    <select
                      id="detail-assignee"
                      className="field-select"
                      value={agentDraft}
                      onChange={(e) => {
                        editRevisionRef.current += 1;
                        setAgentDraft(e.target.value);
                        setDirtyState(true);
                        setSaveMessage(null);
                        setSaveError(null);
                      }}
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

                <div className="toolbar-row">
                  <span className="ticket-id">
                    Updated {formatRelativeTime(ticket.updated_at)}
                  </span>
                  <button
                    type="submit"
                    className="btn btn-sm btn-primary"
                    disabled={isSavingActiveTicket}
                  >
                    {isSavingActiveTicket ? "Saving..." : "Save Changes"}
                  </button>
                </div>
              </form>

              {/* Review Gates */}
              <section className="detail-section">
                <h3 className="detail-section-title">
                  Review Gates ({detail.review_gates.length})
                </h3>
                {detail.review_gates.length === 0 ? (
                  <span className="view-subtitle">
                    No pull request review gates linked yet.
                  </span>
                ) : (
                  detail.review_gates.map((gate) => (
                    <div
                      key={`${gate.repository}#${gate.pr_number}`}
                      className="detail-row-card"
                    >
                      <div className="toolbar-row">
                        <strong>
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
                      <span className="ticket-id">
                        Head {gate.head_sha.slice(0, 10)} (gen{" "}
                        {gate.head_generation}) · Approvals:{" "}
                        {gate.current_approvals}/{gate.required_approvals}
                      </span>
                    </div>
                  ))
                )}
              </section>

              {/* Execution Runs */}
              <section className="detail-section">
                <h3 className="detail-section-title">
                  Execution Runs ({detail.executions.length})
                </h3>
                {detail.executions.length === 0 ? (
                  <span className="view-subtitle">
                    No execution runs recorded for this ticket.
                  </span>
                ) : (
                  detail.executions.map((run) => (
                    <div key={run.execution_id} className="detail-row-card">
                      <div className="toolbar-row">
                        <span>
                          <strong>{run.agent_name}</strong> ·{" "}
                          {formatRuntimeLabel(run.runtime)}
                        </span>
                        <span className={outcomePillClass(run.outcome)}>
                          {run.outcome}
                        </span>
                      </div>
                      <span className="ticket-id">
                        {run.execution_id} · started{" "}
                        {formatRelativeTime(run.started_at)}
                      </span>
                      {run.hold_reason ? (
                        <span className="view-subtitle">
                          Hold: {run.hold_reason}
                        </span>
                      ) : null}
                    </div>
                  ))
                )}
              </section>

              {/* Pending Questions */}
              <section className="detail-section">
                <h3 className="detail-section-title">
                  Clarification Questions ({detail.pending_questions.length})
                </h3>
                {detail.pending_questions.length === 0 ? (
                  <span className="view-subtitle">
                    No questions linked to this ticket.
                  </span>
                ) : (
                  detail.pending_questions.map((q) => (
                    <div key={q.id} className="detail-row-card">
                      <div className="toolbar-row">
                        <strong>{q.question}</strong>
                        <span
                          className={
                            q.status === "pending"
                              ? "pill pill-blocked"
                              : "pill"
                          }
                        >
                          {q.status}
                        </span>
                      </div>
                      {q.answer ? (
                        <span className="view-subtitle">
                          Answer: {q.answer}
                        </span>
                      ) : null}
                    </div>
                  ))
                )}
              </section>

              {/* Child Tickets */}
              <section className="detail-section">
                <h3 className="detail-section-title">
                  Child Tickets ({detail.child_tickets.length})
                </h3>
                {detail.child_tickets.length === 0 ? (
                  <span className="view-subtitle">
                    No child tickets spawned.
                  </span>
                ) : (
                  detail.child_tickets.map((child) => (
                    <button
                      key={child.id}
                      type="button"
                      className="attention-item"
                      onClick={() => onSelectTicket(child.id)}
                    >
                      <div>
                        <div className="attention-item-title">{child.title}</div>
                        <div className="attention-item-summary">{child.id}</div>
                      </div>
                      <span className={stagePillClass(child.stage)}>
                        {formatStageLabel(child.stage)}
                      </span>
                    </button>
                  ))
                )}
              </section>
            </>
          )}
        </div>
      </aside>
    </>
  );
}
