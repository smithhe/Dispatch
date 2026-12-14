import { useEffect, useRef, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import { formatRelativeTime, formatStageLabel } from "../lib/format";
import type {
  InboxCardItem,
  InboxResolutionAction,
  InboxStatusFilter,
  OwnerDecisionCardKind,
  TerminalOutcome,
} from "../types";

function formatCardKindLabel(kind: OwnerDecisionCardKind): string {
  switch (kind) {
    case "clarification_question":
      return "Clarification";
    case "plan_action_approval":
      return "Plan Approval";
    case "infra_exact_plan_approval":
      return "Infra Exact Plan";
    case "escalation_hold_resolution":
      return "Hold / Escalation";
  }
}

function cardKindPillClass(kind: OwnerDecisionCardKind): string {
  switch (kind) {
    case "clarification_question":
      return "pill pill-running";
    case "plan_action_approval":
      return "pill pill-review";
    case "infra_exact_plan_approval":
      return "pill pill-blocked";
    case "escalation_hold_resolution":
      return "pill pill-stopped";
  }
}

function formatResolutionActionLabel(action: InboxResolutionAction): string {
  switch (action) {
    case "accept":
      return "Accepted";
    case "choose_alternative":
      return "Alternative Chosen";
    case "request_changes":
      return "Changes Requested";
    case "ask_question":
      return "Question Asked";
  }
}

export function InboxView() {
  const api = useWorkspaceApi();
  const navigate = useNavigate();
  const queryClient = useQueryClient();

  const [statusFilter, setStatusFilter] =
    useState<InboxStatusFilter>("pending");
  const [kindFilter, setKindFilter] = useState<OwnerDecisionCardKind | "">("");
  const [selectedCardId, setSelectedCardId] = useState<string | null>(null);
  const [selectedOption, setSelectedOption] = useState<string>("");
  const [note, setNote] = useState<string>("");
  const [terminalOutcome, setTerminalOutcome] = useState<TerminalOutcome | "">(
    "",
  );
  const [actionError, setActionError] = useState<string | null>(null);
  const [actionSuccess, setActionSuccess] = useState<string | null>(null);

  const inboxQuery = useQuery({
    queryKey: ["inbox", statusFilter, kindFilter],
    queryFn: ({ signal }) =>
      api.listInbox(
        {
          status: statusFilter,
          kind: kindFilter || undefined,
        },
        signal,
      ),
    staleTime: 10_000,
    retry: false,
  });

  const cards = inboxQuery.data?.cards ?? [];
  const activeCard: InboxCardItem | null =
    cards.find((c) => c.id === selectedCardId) ?? cards[0] ?? null;
  const activeCardIdRef = useRef<string | null>(null);
  activeCardIdRef.current = activeCard?.id ?? null;

  useEffect(() => {
    if (activeCard) {
      setSelectedOption(activeCard.options[0] ?? "");
      setNote("");
      setTerminalOutcome("");
      setActionError(null);
    }
  }, [activeCard?.id]);

  const resolveMutation = useMutation({
    mutationFn: (payload: {
      cardId: string;
      action: InboxResolutionAction;
      selected_option?: string;
      note?: string;
      terminal_outcome?: TerminalOutcome;
    }) =>
      api.resolveInboxCard(payload.cardId, {
        action: payload.action,
        selected_option: payload.selected_option,
        note: payload.note,
        terminal_outcome: payload.terminal_outcome,
      }),
    onSuccess: (res, variables) => {
      if (activeCardIdRef.current === variables.cardId) {
        setActionError(null);
        setNote("");
        setTerminalOutcome("");
      }
      if (res.card.status === "pending") {
        setActionSuccess(
          "Follow-up question recorded — card remains pending in your Decision Inbox.",
        );
      } else {
        const extras: string[] = [];
        if (res.answered_questions > 0) {
          extras.push(`${res.answered_questions} linked question(s) answered`);
        }
        if (res.ticket_unblocked) {
          extras.push("blocked ticket restored to prior stage");
        }
        setActionSuccess(
          `Decision recorded (${formatResolutionActionLabel(res.card.resolution?.action ?? "accept")})${extras.length > 0 ? ` — ${extras.join(", ")}` : ""}.`,
        );
      }
      void queryClient.invalidateQueries({ queryKey: ["inbox"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
      void queryClient.invalidateQueries({ queryKey: ["tickets"] });
    },
    onError: (err, variables) => {
      if (activeCardIdRef.current !== variables.cardId) {
        return;
      }
      setActionSuccess(null);
      setActionError(
        err instanceof ApiError
          ? err.message
          : "Unable to submit decision right now.",
      );
    },
  });

  function submitAction(action: InboxResolutionAction) {
    if (!activeCard) return;
    setActionError(null);
    setActionSuccess(null);

    const trimmedNote = note.trim();
    if (action === "choose_alternative") {
      if (activeCard.is_unknown_outcome_hold) {
        setActionError(
          "Unknown-outcome holds require explicit terminal reconciliation or a follow-up question.",
        );
        return;
      }
      if (!selectedOption) {
        setActionError("Select an alternative option before submitting.");
        return;
      }
      resolveMutation.mutate({
        cardId: activeCard.id,
        action,
        selected_option: selectedOption,
        note: trimmedNote || undefined,
      });
      return;
    }

    if (
      (action === "request_changes" || action === "ask_question") &&
      trimmedNote.length === 0
    ) {
      setActionError(
        action === "request_changes"
          ? "Enter a note describing the requested changes."
          : "Enter your follow-up question in the note field.",
      );
      return;
    }

    if (action === "request_changes" && activeCard.is_unknown_outcome_hold) {
      setActionError(
        "Use Ask a question for a non-terminal follow-up, or confirm a terminal outcome to reconcile this hold.",
      );
      return;
    }

    if (action === "accept" && activeCard.is_unknown_outcome_hold) {
      if (!terminalOutcome) {
        setActionError(
          "Select the confirmed terminal outcome (Completed, Failed, or Cancelled) before reconciling this hold.",
        );
        return;
      }
      resolveMutation.mutate({
        cardId: activeCard.id,
        action,
        note: trimmedNote || undefined,
        terminal_outcome: terminalOutcome,
      });
      return;
    }

    resolveMutation.mutate({
      cardId: activeCard.id,
      action,
      note: trimmedNote || undefined,
    });
  }

  return (
    <>
      <div className="view-header">
        <div>
          <h1 className="view-title">Decision Inbox</h1>
          <p className="view-subtitle">
            Human-action-only queue for clarifications, guarded approvals,
            exact-plan infra checks, and execution holds
          </p>
        </div>
        <div className="pill-group">
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void inboxQuery.refetch()}
          >
            Refresh
          </button>
        </div>
      </div>

      {/* Filter Tabs & Kind Selector */}
      <div className="toolbar-row" style={{ marginBottom: 12 }}>
        <div className="tab-group" role="tablist" aria-label="Inbox status">
          {(
            [
              {
                id: "pending",
                label: `Pending (${inboxQuery.data?.pending_count ?? 0})`,
              },
              {
                id: "resolved",
                label: `Resolved (${inboxQuery.data?.resolved_count ?? 0})`,
              },
              { id: "all", label: "All" },
            ] as const
          ).map((tab) => (
            <button
              key={tab.id}
              type="button"
              role="tab"
              aria-selected={statusFilter === tab.id}
              className={`tab-btn${statusFilter === tab.id ? " active" : ""}`}
              onClick={() => {
                setStatusFilter(tab.id);
                setActionError(null);
                setActionSuccess(null);
              }}
            >
              {tab.label}
            </button>
          ))}
        </div>

        <select
          className="field-select"
          aria-label="Filter by decision kind"
          style={{ maxWidth: 220 }}
          value={kindFilter}
          onChange={(event) =>
            setKindFilter(event.target.value as OwnerDecisionCardKind | "")
          }
        >
          <option value="">All decision types</option>
          <option value="clarification_question">Clarification Question</option>
          <option value="plan_action_approval">Plan / Action Approval</option>
          <option value="infra_exact_plan_approval">
            Infra Exact-Plan Approval
          </option>
          <option value="escalation_hold_resolution">
            Escalation / Hold Resolution
          </option>
        </select>
      </div>

      {inboxQuery.isError && inboxQuery.data ? (
        <div className="offline-banner" role="status">
          <span>
            Unable to refresh Decision Inbox from dispatch-server. Showing last
            loaded cards.
          </span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void inboxQuery.refetch()}
          >
            Retry
          </button>
        </div>
      ) : null}

      {actionSuccess ? (
        <div className="success-banner" role="status">
          {actionSuccess}
        </div>
      ) : null}

      {inboxQuery.isLoading && !inboxQuery.data ? (
        <section className="placeholder-card">
          <p>Loading Decision Inbox cards...</p>
        </section>
      ) : inboxQuery.isError && !inboxQuery.data ? (
        <div className="offline-banner" role="status">
          <span>
            {inboxQuery.error instanceof ApiError &&
            inboxQuery.error.status === 401
              ? "Owner sign-in is required to view the Decision Inbox."
              : "Unable to load Decision Inbox from dispatch-server."}
          </span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void inboxQuery.refetch()}
          >
            Retry
          </button>
        </div>
      ) : cards.length === 0 ? (
        <section className="placeholder-card">
          <h2 className="dash-card-title">Inbox Zero</h2>
          <p>
            No {statusFilter === "all" ? "" : `${statusFilter} `}decision cards
            require your attention right now.
          </p>
        </section>
      ) : (
        <div className="inbox-split">
          {/* Left queue list */}
          <div
            className="inbox-queue"
            role="listbox"
            aria-label="Decision cards queue"
          >
            {cards.map((card) => {
              const isSelected = activeCard?.id === card.id;
              return (
                <button
                  key={card.id}
                  type="button"
                  role="option"
                  aria-selected={isSelected}
                  className={`inbox-queue-item${isSelected ? " active" : ""}`}
                  onClick={() => {
                    setSelectedCardId(card.id);
                    setActionError(null);
                    setActionSuccess(null);
                  }}
                >
                  <div className="inbox-queue-head">
                    <span className={cardKindPillClass(card.kind)}>
                      {formatCardKindLabel(card.kind)}
                    </span>
                    <span
                      className={
                        card.status === "pending"
                          ? "pill pill-blocked"
                          : "pill pill-done"
                      }
                    >
                      {card.status}
                    </span>
                  </div>
                  <div className="inbox-queue-title">{card.title}</div>
                  <div className="inbox-queue-meta">
                    <span>{card.project_id}</span>
                    {card.requested_by_name ? (
                      <span>· {card.requested_by_name}</span>
                    ) : null}
                    <span>· {formatRelativeTime(card.created_at)}</span>
                  </div>
                </button>
              );
            })}
          </div>

          {/* Right structured card viewer */}
          {activeCard ? (
            <section
              className="inbox-viewer"
              aria-label={`Decision Card: ${activeCard.title}`}
            >
              <div className="inbox-viewer-head">
                <div>
                  <div className="pill-group" style={{ marginBottom: 6 }}>
                    <span className={cardKindPillClass(activeCard.kind)}>
                      {formatCardKindLabel(activeCard.kind)}
                    </span>
                    <span
                      className={
                        activeCard.status === "pending"
                          ? "pill pill-blocked"
                          : "pill pill-done"
                      }
                    >
                      {activeCard.status}
                    </span>
                    <span className="ticket-id">{activeCard.id}</span>
                  </div>
                  <h2 className="inbox-viewer-title">{activeCard.title}</h2>
                </div>
              </div>

              {/* Linked context strip */}
              <div className="pill-group">
                <span className="pill">Project: {activeCard.project_id}</span>
                {activeCard.goal_id ? (
                  <button
                    type="button"
                    className="btn btn-sm btn-ghost"
                    onClick={() =>
                      void navigate({
                        to: "/board",
                        search: { goalId: activeCard.goal_id },
                      })
                    }
                  >
                    Goal: {activeCard.goal_title ?? activeCard.goal_id}
                  </button>
                ) : null}
                {activeCard.ticket_id ? (
                  <button
                    type="button"
                    className="btn btn-sm btn-ghost"
                    onClick={() =>
                      void navigate({
                        to: "/board",
                        search: { ticket: activeCard.ticket_id },
                      })
                    }
                  >
                    Ticket: {activeCard.ticket_title ?? activeCard.ticket_id}
                    {activeCard.ticket_stage
                      ? ` (${formatStageLabel(activeCard.ticket_stage)})`
                      : ""}
                  </button>
                ) : null}
                {activeCard.requested_by_name ? (
                  <span className="pill">
                    Requested by: {activeCard.requested_by_name}
                  </span>
                ) : null}
                {activeCard.repository ? (
                  <span className="pill">Repo: {activeCard.repository}</span>
                ) : null}
                {activeCard.target_environment ? (
                  <span className="pill">
                    Env: {activeCard.target_environment.name} (
                    {activeCard.target_environment.tier})
                  </span>
                ) : null}
              </div>

              {/* Structured decision sections */}
              <div className="inbox-sections">
                <div className="inbox-section-box">
                  <h3 className="inbox-section-label">Why you</h3>
                  <p>{activeCard.why_you}</p>
                </div>

                <div className="inbox-section-box inbox-section-highlight">
                  <h3 className="inbox-section-label">Recommendation</h3>
                  <p>{activeCard.recommendation}</p>
                </div>

                <div className="inbox-section-box">
                  <h3 className="inbox-section-label">Evidence</h3>
                  {activeCard.evidence.length === 0 ? (
                    <p className="view-subtitle">
                      No additional artifacts or references attached.
                    </p>
                  ) : (
                    <ul className="evidence-list">
                      {activeCard.evidence.map((ev, idx) => (
                        <li key={`${ev.label}-${idx}`} className="evidence-item">
                          <span className="pill">{ev.label}</span>
                          <code className="mono-ref">{ev.reference}</code>
                        </li>
                      ))}
                    </ul>
                  )}
                </div>

                <div className="form-row-2">
                  <div className="inbox-section-box">
                    <h3 className="inbox-section-label">Impact</h3>
                    <p>{activeCard.impact}</p>
                  </div>
                  <div className="inbox-section-box">
                    <h3 className="inbox-section-label">After your answer</h3>
                    <p>{activeCard.after_your_answer}</p>
                  </div>
                </div>
              </div>

              {activeCard.follow_up_questions &&
              activeCard.follow_up_questions.length > 0 ? (
                <div className="inbox-section-box" aria-label="Follow-up questions">
                  <h3 className="inbox-section-label">Follow-up questions</h3>
                  <ul className="evidence-list">
                    {activeCard.follow_up_questions.map((fq, idx) => (
                      <li
                        key={`${fq.asked_at}-${idx}`}
                        className="evidence-item"
                      >
                        <span className="pill">{fq.asked_by}</span>
                        <span>{fq.question}</span>
                        <span className="ticket-id">
                          {formatRelativeTime(fq.asked_at)}
                        </span>
                      </li>
                    ))}
                  </ul>
                </div>
              ) : null}

              {activeCard.status === "resolved" && activeCard.resolution ? (
                <div className="detail-row-card" aria-label="Resolution summary">
                  <div className="toolbar-row">
                    <strong>
                      {formatResolutionActionLabel(
                        activeCard.resolution.action,
                      )}
                    </strong>
                    {activeCard.resolution.resolved_by ? (
                      <span className="ticket-id">
                        by {activeCard.resolution.resolved_by}
                        {activeCard.resolution.resolved_at
                          ? ` · ${formatRelativeTime(activeCard.resolution.resolved_at)}`
                          : ""}
                      </span>
                    ) : null}
                  </div>
                  <p style={{ margin: 0 }}>{activeCard.resolution.summary}</p>
                </div>
              ) : (
                <div className="inbox-actions-panel">
                  {activeCard.options.length > 0 ? (
                    <div className="form-field">
                      <label htmlFor="inbox-alt-option">
                        Alternative options
                      </label>
                      <select
                        id="inbox-alt-option"
                        className="field-select"
                        value={selectedOption}
                        onChange={(event) =>
                          setSelectedOption(event.target.value)
                        }
                      >
                        {activeCard.options.map((opt) => (
                          <option key={opt} value={opt}>
                            {opt}
                          </option>
                        ))}
                      </select>
                    </div>
                  ) : null}

                  {activeCard.is_unknown_outcome_hold ? (
                    <div className="form-field">
                      <label htmlFor="inbox-terminal-outcome">
                        Confirmed terminal outcome (required to reconcile hold)
                      </label>
                      <select
                        id="inbox-terminal-outcome"
                        className="field-select"
                        value={terminalOutcome}
                        onChange={(event) =>
                          setTerminalOutcome(
                            event.target.value as TerminalOutcome | "",
                          )
                        }
                      >
                        <option value="">
                          Select confirmed terminal outcome...
                        </option>
                        <option value="completed">Completed</option>
                        <option value="failed">Failed</option>
                        <option value="cancelled">Cancelled</option>
                      </select>
                    </div>
                  ) : null}

                  <div className="form-field">
                    <label htmlFor="inbox-decision-note">
                      Note / change request / follow-up question
                    </label>
                    <textarea
                      id="inbox-decision-note"
                      className="field-textarea"
                      rows={3}
                      placeholder="Optional note for Accept / Choose alternative; required for Request changes or Ask a question..."
                      value={note}
                      onChange={(event) => setNote(event.target.value)}
                    />
                  </div>

                  {actionError ? (
                    <div className="form-error" role="alert">
                      {actionError}
                    </div>
                  ) : null}

                  <div className="pill-group">
                    <button
                      type="button"
                      className="btn btn-primary"
                      disabled={
                        resolveMutation.isPending ||
                        (activeCard.is_unknown_outcome_hold && !terminalOutcome)
                      }
                      onClick={() => submitAction("accept")}
                    >
                      {activeCard.is_unknown_outcome_hold
                        ? "Reconcile Hold"
                        : "Accept"}
                    </button>
                    {!activeCard.is_unknown_outcome_hold ? (
                      <>
                        <button
                          type="button"
                          className="btn"
                          disabled={
                            resolveMutation.isPending ||
                            activeCard.options.length === 0
                          }
                          onClick={() => submitAction("choose_alternative")}
                        >
                          Choose alternative
                        </button>
                        <button
                          type="button"
                          className="btn btn-warning"
                          disabled={resolveMutation.isPending}
                          onClick={() => submitAction("request_changes")}
                        >
                          Request changes
                        </button>
                      </>
                    ) : null}
                    <button
                      type="button"
                      className="btn"
                      disabled={resolveMutation.isPending}
                      onClick={() => submitAction("ask_question")}
                    >
                      Ask a question
                    </button>
                  </div>
                </div>
              )}
            </section>
          ) : null}
        </div>
      )}
    </>
  );
}
