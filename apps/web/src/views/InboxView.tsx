import { useEffect, useRef, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import {
  formatAgentInitials,
  formatRelativeTime,
  formatStageLabel,
  resolveProductName,
} from "../lib/format";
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

function cardKindTone(
  kind: OwnerDecisionCardKind,
): "clarification" | "plan" | "infra" | "hold" {
  switch (kind) {
    case "clarification_question":
      return "clarification";
    case "plan_action_approval":
      return "plan";
    case "infra_exact_plan_approval":
      return "infra";
    case "escalation_hold_resolution":
      return "hold";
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

function isMonospaceEvidence(kind: string): boolean {
  const normalized = kind.toLowerCase();
  return (
    normalized === "artifact" ||
    normalized === "log" ||
    normalized === "diff" ||
    normalized === "commit" ||
    normalized === "pr" ||
    normalized === "file"
  );
}

export function InboxView({
  initialCardId,
}: {
  initialCardId?: string;
} = {}) {
  const api = useWorkspaceApi();
  const navigate = useNavigate();
  const queryClient = useQueryClient();

  const [statusFilter, setStatusFilter] =
    useState<InboxStatusFilter>("pending");
  const [kindFilter, setKindFilter] = useState<OwnerDecisionCardKind | "">("");
  const [selectedCardId, setSelectedCardId] = useState<string | null>(
    initialCardId ?? null,
  );
  const deepLinkedCardRef = useRef<string | null>(null);
  const [selectedOption, setSelectedOption] = useState<string>("");
  const [note, setNote] = useState<string>("");
  const [terminalOutcome, setTerminalOutcome] = useState<TerminalOutcome | "">(
    "",
  );
  const [actionError, setActionError] = useState<string | null>(null);
  const [actionSuccess, setActionSuccess] = useState<string | null>(null);

  useEffect(() => {
    if (initialCardId) {
      setSelectedCardId(initialCardId);
    }
  }, [initialCardId]);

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
  const pendingCount = inboxQuery.data?.pending_count ?? 0;
  const resolvedCount = inboxQuery.data?.resolved_count ?? 0;

  useEffect(() => {
    if (
      initialCardId &&
      deepLinkedCardRef.current !== initialCardId &&
      inboxQuery.isSuccess &&
      statusFilter === "pending" &&
      !cards.some((c) => c.id === initialCardId) &&
      resolvedCount > 0
    ) {
      deepLinkedCardRef.current = initialCardId;
      setStatusFilter("all");
    }
  }, [cards, inboxQuery.isSuccess, initialCardId, resolvedCount, statusFilter]);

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
    <div className="inbox-page">
      <header className="inbox-header">
        <div className="inbox-header-copy">
          <span className="dash-eyebrow">Workspace</span>
          <div className="inbox-title-row">
            <h1 className="dash-hero-title">Decision Inbox</h1>
            {inboxQuery.data ? (
              <span className="inbox-count-meta">
                {pendingCount > 0 ? `${pendingCount} pending` : "All clear"}
              </span>
            ) : null}
          </div>
        </div>

        <div className="inbox-header-controls">
          <div className="segmented" role="tablist" aria-label="Inbox status">
            {(
              [
                {
                  id: "pending",
                  label: `Pending (${pendingCount})`,
                },
                {
                  id: "resolved",
                  label: `Resolved (${resolvedCount})`,
                },
                { id: "all", label: "All" },
              ] as const
            ).map((tab) => (
              <button
                key={tab.id}
                type="button"
                role="tab"
                aria-selected={statusFilter === tab.id}
                className={`segmented-btn${statusFilter === tab.id ? " active" : ""}`}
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
            className="field-select inbox-kind-select"
            aria-label="Filter by decision kind"
            value={kindFilter}
            onChange={(event) =>
              setKindFilter(event.target.value as OwnerDecisionCardKind | "")
            }
          >
            <option value="">All decision types</option>
            <option value="clarification_question">Clarification</option>
            <option value="plan_action_approval">Plan Approval</option>
            <option value="infra_exact_plan_approval">Infra Exact Plan</option>
            <option value="escalation_hold_resolution">Hold / Escalation</option>
          </select>

          <button
            type="button"
            className={`dash-action-icon${inboxQuery.isFetching ? " is-spinning" : ""}`}
            aria-label="Refresh"
            title="Refresh Decision Inbox"
            onClick={() => void inboxQuery.refetch()}
          >
            <svg
              width="14"
              height="14"
              viewBox="0 0 16 16"
              fill="none"
              aria-hidden="true"
            >
              <path
                d="M13.5 8a5.5 5.5 0 1 1-1.35-3.6M13.5 2.75v2.75h-2.75"
                stroke="currentColor"
                strokeWidth="1.45"
                strokeLinecap="round"
                strokeLinejoin="round"
              />
            </svg>
          </button>
        </div>
      </header>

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
          <span>{actionSuccess}</span>
          <button
            type="button"
            className="inbox-banner-dismiss"
            aria-label="Dismiss notification"
            onClick={() => setActionSuccess(null)}
          >
            ×
          </button>
        </div>
      ) : null}

      {inboxQuery.isLoading && !inboxQuery.data ? (
        <section className="inbox-empty-card">
          <p className="inbox-empty-sub">Loading Decision Inbox cards...</p>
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
        <section className="inbox-empty-card">
          <div className="inbox-empty-icon" aria-hidden="true">
            <svg width="20" height="20" viewBox="0 0 20 20" fill="none">
              <path
                d="M5 10.5l3.2 3.2L15 7"
                stroke="currentColor"
                strokeWidth="1.75"
                strokeLinecap="round"
                strokeLinejoin="round"
              />
            </svg>
          </div>
          <h2 className="inbox-empty-title">Inbox Zero</h2>
          <p className="inbox-empty-sub">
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
              const tone = cardKindTone(card.kind);
              return (
                <button
                  key={card.id}
                  type="button"
                  role="option"
                  aria-selected={isSelected}
                  className={`inbox-queue-item inbox-tone-${tone}${isSelected ? " active" : ""}`}
                  onClick={() => {
                    setSelectedCardId(card.id);
                    setActionError(null);
                    setActionSuccess(null);
                  }}
                >
                  <div className="inbox-queue-head">
                    <div className="inbox-queue-badges">
                      <span className={cardKindPillClass(card.kind)}>
                        {formatCardKindLabel(card.kind)}
                      </span>
                      {card.status === "resolved" ? (
                        <span className="pill pill-done">Resolved</span>
                      ) : null}
                    </div>
                    <span className="inbox-queue-time">
                      {formatRelativeTime(card.created_at)}
                    </span>
                  </div>

                  <div className="inbox-queue-title">{card.title}</div>

                  <div className="inbox-queue-meta">
                    {card.requested_by_name ? (
                      <span className="inbox-queue-agent">
                        <span className="inbox-monogram" aria-hidden="true">
                          {formatAgentInitials(card.requested_by_name)}
                        </span>
                        <span className="inbox-queue-agent-name">
                          {card.requested_by_name}
                        </span>
                      </span>
                    ) : null}
                    <span className="inbox-queue-product">
                      {resolveProductName(card.product_id, card.product_name)}
                    </span>
                  </div>
                </button>
              );
            })}
          </div>

          {/* Right structured card viewer */}
          {activeCard ? (
            <section
              className={`inbox-viewer inbox-viewer-${cardKindTone(activeCard.kind)}`}
              aria-label={`Decision Card: ${activeCard.title}`}
            >
              <header className="inbox-viewer-head">
                <div className="inbox-viewer-status-row">
                  <div className="inbox-viewer-badges">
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
                      {activeCard.status === "pending" ? "Pending" : "Resolved"}
                    </span>
                    {activeCard.is_unknown_outcome_hold ? (
                      <span className="inbox-hold-flag">
                        Requires outcome confirmation
                      </span>
                    ) : null}
                  </div>
                  <div className="inbox-viewer-header-actions">
                    <span
                      className="inbox-viewer-time"
                      title={`Card ID: ${activeCard.id}`}
                    >
                      {formatRelativeTime(activeCard.created_at)}
                    </span>
                    {activeCard.comms_room_id ? (
                      <button
                        type="button"
                        className="inbox-open-room-cta"
                        onClick={() =>
                          void navigate({
                            to: "/comms",
                            search: { room: activeCard.comms_room_id },
                          })
                        }
                      >
                        <svg
                          width="13"
                          height="13"
                          viewBox="0 0 16 16"
                          fill="none"
                          aria-hidden="true"
                        >
                          <path
                            d="M2.5 3.75A1.75 1.75 0 0 1 4.25 2h7.5A1.75 1.75 0 0 1 13.5 3.75v5.5A1.75 1.75 0 0 1 11.75 11H6.2l-2.8 2.4c-.36.3-.9.05-.9-.42V3.75Z"
                            stroke="currentColor"
                            strokeWidth="1.35"
                            strokeLinejoin="round"
                          />
                        </svg>
                        <span>Open Agent Room</span>
                        <span className="inbox-open-room-arrow" aria-hidden="true">
                          →
                        </span>
                      </button>
                    ) : null}
                  </div>
                </div>

                <h2 className="inbox-viewer-title">{activeCard.title}</h2>

                {/* Single-row metadata strip */}
                <div className="inbox-context-strip" aria-label="Decision metadata">
                  {activeCard.requested_by_name ? (
                    <span className="inbox-meta-item" title="Requested by">
                      <span className="inbox-monogram" aria-hidden="true">
                        {formatAgentInitials(activeCard.requested_by_name)}
                      </span>
                      <span className="inbox-meta-label">Requested by</span>
                      <span className="inbox-meta-val">
                        {activeCard.requested_by_name}
                      </span>
                    </span>
                  ) : null}

                  <span className="inbox-meta-item" title="Product">
                    <span className="inbox-meta-label">Product</span>
                    <span className="inbox-meta-val">
                      {resolveProductName(
                        activeCard.product_id,
                        activeCard.product_name,
                      )}
                    </span>
                  </span>

                  {activeCard.project_id ? (
                    <button
                      type="button"
                      className="inbox-meta-link"
                      onClick={() =>
                        void navigate({
                          to: "/board",
                          search: { projectId: activeCard.project_id },
                        })
                      }
                    >
                      <span className="inbox-meta-label">Project</span>
                      <span className="inbox-meta-val">
                        {activeCard.project_title ?? activeCard.project_id}
                      </span>
                      <span className="inbox-ctx-arrow" aria-hidden="true">
                        ↗
                      </span>
                    </button>
                  ) : null}

                  {activeCard.ticket_id ? (
                    <button
                      type="button"
                      className="inbox-meta-link"
                      onClick={() =>
                        void navigate({
                          to: "/board",
                          search: { ticket: activeCard.ticket_id },
                        })
                      }
                    >
                      <span className="inbox-meta-label">Ticket</span>
                      <span className="inbox-meta-val">
                        {activeCard.ticket_title ?? activeCard.ticket_id}
                      </span>
                      {activeCard.ticket_stage ? (
                        <span className="inbox-ctx-stage">
                          {formatStageLabel(activeCard.ticket_stage)}
                        </span>
                      ) : null}
                      <span className="inbox-ctx-arrow" aria-hidden="true">
                        ↗
                      </span>
                    </button>
                  ) : null}

                  {activeCard.repository ? (
                    <span
                      className="inbox-meta-item inbox-ctx-mono"
                      title="Repository"
                    >
                      <span className="inbox-meta-label">Repo</span>
                      <span className="inbox-meta-val">
                        {activeCard.repository}
                      </span>
                    </span>
                  ) : null}

                  {activeCard.target_environment ? (
                    <span
                      className="inbox-meta-item"
                      title="Target environment"
                    >
                      <span className="inbox-meta-label">Env</span>
                      <span className="inbox-meta-val">
                        {activeCard.target_environment.name} (
                        {activeCard.target_environment.tier})
                      </span>
                    </span>
                  ) : null}
                </div>
              </header>

              {/* Structured decision brief */}
              <div className="inbox-brief">
                <div
                  className={`inbox-recommendation-hero${
                    activeCard.is_unknown_outcome_hold
                      ? " inbox-recommendation-hold"
                      : ""
                  }`}
                >
                  <h3 className="inbox-section-label">Recommendation</h3>
                  <p className="inbox-recommendation-body">
                    {activeCard.recommendation}
                  </p>
                </div>

                <div className="inbox-details-grid" aria-label="Decision details">
                  <div className="inbox-detail-col">
                    <h3 className="inbox-section-label">Why you</h3>
                    <p>{activeCard.why_you}</p>
                  </div>
                  <div className="inbox-detail-col">
                    <h3 className="inbox-section-label">Impact</h3>
                    <p>{activeCard.impact}</p>
                  </div>
                  <div className="inbox-detail-col">
                    <h3 className="inbox-section-label">After your answer</h3>
                    <p>{activeCard.after_your_answer}</p>
                  </div>
                </div>

                {activeCard.evidence.length > 0 ? (
                  <div className="inbox-evidence-section">
                    <h3 className="inbox-section-label">Evidence</h3>
                    <ul className="evidence-list">
                      {activeCard.evidence.map((ev, idx) => (
                        <li
                          key={`${ev.label}-${idx}`}
                          className="evidence-item"
                        >
                          <span className="inbox-evidence-tag">{ev.label}</span>
                          {isMonospaceEvidence(ev.kind) ? (
                            <code className="mono-ref inbox-evidence-code">
                              {ev.reference}
                            </code>
                          ) : (
                            <span className="inbox-evidence-text">
                              {ev.reference}
                            </span>
                          )}
                        </li>
                      ))}
                    </ul>
                  </div>
                ) : null}
              </div>

              {activeCard.follow_up_questions &&
              activeCard.follow_up_questions.length > 0 ? (
                <div
                  className="inbox-evidence-section"
                  aria-label="Follow-up questions"
                >
                  <h3 className="inbox-section-label">Follow-up questions</h3>
                  <ul className="inbox-followup-list">
                    {activeCard.follow_up_questions.map((fq, idx) => (
                      <li
                        key={`${fq.asked_at}-${idx}`}
                        className="inbox-followup-item"
                      >
                        <div className="inbox-followup-head">
                          <span className="inbox-followup-author">
                            {fq.asked_by}
                          </span>
                          <span className="inbox-followup-time">
                            {formatRelativeTime(fq.asked_at)}
                          </span>
                        </div>
                        <p className="inbox-followup-text">{fq.question}</p>
                      </li>
                    ))}
                  </ul>
                </div>
              ) : null}

              {activeCard.status === "resolved" && activeCard.resolution ? (
                <div
                  className="inbox-resolution-card"
                  aria-label="Resolution summary"
                >
                  <div className="inbox-resolution-head">
                    <span className="inbox-resolution-badge">
                      <svg
                        width="13"
                        height="13"
                        viewBox="0 0 16 16"
                        fill="none"
                        aria-hidden="true"
                      >
                        <path
                          d="M3.5 8.5l3 3 6-6.5"
                          stroke="currentColor"
                          strokeWidth="1.6"
                          strokeLinecap="round"
                          strokeLinejoin="round"
                        />
                      </svg>
                      {formatResolutionActionLabel(
                        activeCard.resolution.action,
                      )}
                    </span>
                    {activeCard.resolution.resolved_by ? (
                      <span className="inbox-resolution-meta">
                        by {activeCard.resolution.resolved_by}
                        {activeCard.resolution.resolved_at
                          ? ` · ${formatRelativeTime(activeCard.resolution.resolved_at)}`
                          : ""}
                      </span>
                    ) : null}
                  </div>
                  <p className="inbox-resolution-summary">
                    {activeCard.resolution.summary}
                  </p>
                </div>
              ) : (
                <div className="inbox-actions-panel">
                  <div className="inbox-actions-head">
                    <h3 className="inbox-section-label">
                      {activeCard.is_unknown_outcome_hold
                        ? "Reconcile execution hold"
                        : "Your decision"}
                    </h3>
                  </div>

                  {activeCard.options.length > 0 ? (
                    <div className="inbox-options-block">
                      <div className="inbox-options-head">
                        <label
                          htmlFor="inbox-alt-option"
                          className="inbox-options-label"
                        >
                          Alternative options
                        </label>
                        <select
                          id="inbox-alt-option"
                          aria-label="Alternative options"
                          className="field-select inbox-field-control inbox-alt-select-inline"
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
                      <div
                        className="inbox-option-cards"
                        role="radiogroup"
                        aria-label="Alternative option choices"
                      >
                        {activeCard.options.map((opt) => {
                          const isSelected = selectedOption === opt;
                          return (
                            <button
                              key={opt}
                              type="button"
                              role="radio"
                              aria-checked={isSelected}
                              className={`inbox-option-card${
                                isSelected ? " is-selected" : ""
                              }`}
                              onClick={() => setSelectedOption(opt)}
                            >
                              <span
                                className="inbox-option-dot"
                                aria-hidden="true"
                              />
                              <span className="inbox-option-text">{opt}</span>
                            </button>
                          );
                        })}
                      </div>
                    </div>
                  ) : null}

                  {activeCard.is_unknown_outcome_hold ? (
                    <div className="form-field inbox-hold-field">
                      <label htmlFor="inbox-terminal-outcome">
                        Confirmed terminal outcome (required to reconcile hold)
                      </label>
                      <select
                        id="inbox-terminal-outcome"
                        className="field-select inbox-field-control"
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
                      className="field-textarea inbox-note-input"
                      rows={3}
                      placeholder={
                        activeCard.is_unknown_outcome_hold
                          ? "Optional reconciliation note; required to ask a follow-up question..."
                          : "Optional note for Accept / Choose alternative; required for Request changes or Ask a question..."
                      }
                      value={note}
                      onChange={(event) => setNote(event.target.value)}
                    />
                  </div>

                  {actionError ? (
                    <div className="form-error" role="alert">
                      {actionError}
                    </div>
                  ) : null}

                  <div className="inbox-action-bar">
                    <div className="inbox-action-primary-group">
                      <button
                        type="button"
                        className="inbox-btn inbox-btn-primary"
                        disabled={
                          resolveMutation.isPending ||
                          (activeCard.is_unknown_outcome_hold &&
                            !terminalOutcome)
                        }
                        onClick={() => submitAction("accept")}
                      >
                        {activeCard.is_unknown_outcome_hold
                          ? "Reconcile Hold"
                          : "Accept"}
                      </button>

                      {!activeCard.is_unknown_outcome_hold &&
                      activeCard.options.length > 0 ? (
                        <button
                          type="button"
                          className="inbox-btn"
                          disabled={resolveMutation.isPending}
                          onClick={() => submitAction("choose_alternative")}
                        >
                          Choose alternative
                        </button>
                      ) : null}

                      {!activeCard.is_unknown_outcome_hold ? (
                        <button
                          type="button"
                          className="inbox-btn inbox-btn-warning"
                          disabled={resolveMutation.isPending}
                          onClick={() => submitAction("request_changes")}
                        >
                          Request changes
                        </button>
                      ) : null}
                    </div>

                    <button
                      type="button"
                      className="inbox-btn inbox-btn-ghost"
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
    </div>
  );
}
