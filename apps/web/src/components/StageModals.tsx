import { type FormEvent, useEffect, useState } from "react";
import type { BlockerInput, OwnerTicketSummary } from "../types";

export interface BlockTicketModalProps {
  ticket: OwnerTicketSummary | null;
  pending: boolean;
  error?: string | null;
  onCancel: () => void;
  onConfirm: (blocker: BlockerInput) => void;
}

export function BlockTicketModal({
  ticket,
  pending,
  error,
  onCancel,
  onConfirm,
}: BlockTicketModalProps) {
  const [reason, setReason] = useState("");
  const [owner, setOwner] = useState("owner");
  const [nextAction, setNextAction] = useState("");
  const [localError, setLocalError] = useState<string | null>(null);

  useEffect(() => {
    if (!ticket) return;
    setReason(ticket.blocker?.reason ?? "");
    setOwner(ticket.blocker?.owner ?? "owner");
    setNextAction(ticket.blocker?.next_action ?? "");
    setLocalError(null);
  }, [ticket]);

  useEffect(() => {
    if (!ticket) return;
    function onKeyDown(e: KeyboardEvent) {
      if (e.key === "Escape") {
        e.preventDefault();
        onCancel();
      }
    }
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [ticket, onCancel]);

  if (!ticket) return null;

  function handleSubmit(event: FormEvent) {
    event.preventDefault();
    if (!reason.trim() || !owner.trim() || !nextAction.trim()) {
      setLocalError("Reason, owner, and next action are all required.");
      return;
    }
    setLocalError(null);
    onConfirm({
      reason: reason.trim(),
      owner: owner.trim(),
      next_action: nextAction.trim(),
    });
  }

  return (
    <div
      className="modal-backdrop"
      role="presentation"
      onClick={(e) => {
        if (e.target === e.currentTarget) onCancel();
      }}
    >
      <div
        className="modal-dialog"
        role="dialog"
        aria-modal="true"
        aria-labelledby="block-modal-title"
      >
        <div className="modal-head">
          <h2 id="block-modal-title" className="modal-title">
            Move to Blocked — {ticket.id}
          </h2>
          <button type="button" className="btn btn-sm" onClick={onCancel}>
            Close
          </button>
        </div>
        <form onSubmit={handleSubmit}>
          <div className="modal-body">
            <p className="view-subtitle">
              Prior stage (<strong>{ticket.stage}</strong>) will be preserved
              automatically for one-click restoration when unblocked.
            </p>
            {localError || error ? (
              <div className="form-error" role="alert">
                {localError || error}
              </div>
            ) : null}
            <div className="form-field">
              <label htmlFor="block-reason">Blocker Reason</label>
              <input
                id="block-reason"
                className="field-input"
                type="text"
                value={reason}
                onChange={(e) => setReason(e.target.value)}
                placeholder="Waiting on upstream API schema approval"
                autoFocus
                required
              />
            </div>
            <div className="form-field">
              <label htmlFor="block-owner">Blocker Owner</label>
              <input
                id="block-owner"
                className="field-input"
                type="text"
                value={owner}
                onChange={(e) => setOwner(e.target.value)}
                placeholder="owner"
                required
              />
            </div>
            <div className="form-field">
              <label htmlFor="block-next">Next Action</label>
              <input
                id="block-next"
                className="field-input"
                type="text"
                value={nextAction}
                onChange={(e) => setNextAction(e.target.value)}
                placeholder="Approve decision card in Inbox"
                required
              />
            </div>
          </div>
          <div className="modal-footer">
            <button type="button" className="btn" onClick={onCancel}>
              Cancel
            </button>
            <button
              type="submit"
              className="btn btn-warning"
              disabled={pending}
            >
              {pending ? "Blocking..." : "Confirm Blocked"}
            </button>
          </div>
        </form>
      </div>
    </div>
  );
}

export interface CompleteTicketModalProps {
  ticket: OwnerTicketSummary | null;
  pending: boolean;
  error?: string | null;
  onCancel: () => void;
  onConfirm: (opts: { verified: boolean; prMerged: boolean }) => void;
}

export function CompleteTicketModal({
  ticket,
  pending,
  error,
  onCancel,
  onConfirm,
}: CompleteTicketModalProps) {
  // The owner attests to each of these, so nothing may be ticked on their behalf.
  const [verified, setVerified] = useState(false);
  const [prMerged, setPrMerged] = useState(false);

  useEffect(() => {
    if (!ticket) return;
    setVerified(false);
    setPrMerged(false);
  }, [ticket]);

  useEffect(() => {
    if (!ticket) return;
    function onKeyDown(e: KeyboardEvent) {
      if (e.key === "Escape") {
        e.preventDefault();
        onCancel();
      }
    }
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [ticket, onCancel]);

  if (!ticket) return null;

  // The server refuses a ticket without these.
  const isAttested = verified && (prMerged || ticket.kind !== "code");

  return (
    <div
      className="modal-backdrop"
      role="presentation"
      onClick={(e) => {
        if (e.target === e.currentTarget) onCancel();
      }}
    >
      <div
        className="modal-dialog"
        role="dialog"
        aria-modal="true"
        aria-labelledby="complete-modal-title"
      >
        <div className="modal-head">
          <h2 id="complete-modal-title" className="modal-title">
            Complete Ticket — {ticket.id}
          </h2>
          <button type="button" className="btn btn-sm" onClick={onCancel}>
            Close
          </button>
        </div>
        <form
          onSubmit={(e) => {
            e.preventDefault();
            if (!isAttested) return;
            onConfirm({ verified, prMerged });
          }}
        >
          <div className="modal-body">
            <p className="view-subtitle">
              {ticket.kind === "code"
                ? "Code tickets require an approved pull request review gate, merged PR, and agreed verification."
                : "Non-code tickets require verification confirmation before moving to Done."}
            </p>
            {error ? (
              <div className="form-error" role="alert">
                {error}
              </div>
            ) : null}
            <label className="status-row">
              <input
                type="checkbox"
                checked={verified}
                onChange={(e) => setVerified(e.target.checked)}
              />
              <span>Verification checks completed</span>
            </label>
            {ticket.kind === "code" ? (
              <label className="status-row">
                <input
                  type="checkbox"
                  checked={prMerged}
                  onChange={(e) => setPrMerged(e.target.checked)}
                />
                <span>Pull request merged with unlocked review gate</span>
              </label>
            ) : null}
          </div>
          <div className="modal-footer">
            <button type="button" className="btn" onClick={onCancel}>
              Cancel
            </button>
            <button
              type="submit"
              className="btn btn-primary"
              disabled={pending || !isAttested}
            >
              {pending ? "Completing..." : "Mark Done"}
            </button>
          </div>
        </form>
      </div>
    </div>
  );
}

export interface StopTicketModalProps {
  ticket: OwnerTicketSummary | null;
  pending: boolean;
  error?: string | null;
  onCancel: () => void;
  onConfirm: (reason: string) => void;
}

export function StopTicketModal({
  ticket,
  pending,
  error,
  onCancel,
  onConfirm,
}: StopTicketModalProps) {
  const [reason, setReason] = useState("Stopped by owner from workspace");

  useEffect(() => {
    if (ticket) {
      setReason("Stopped by owner from workspace");
    }
  }, [ticket]);

  useEffect(() => {
    if (!ticket) return;
    function onKeyDown(e: KeyboardEvent) {
      if (e.key === "Escape") {
        e.preventDefault();
        onCancel();
      }
    }
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [ticket, onCancel]);

  if (!ticket) return null;

  return (
    <div
      className="modal-backdrop"
      role="presentation"
      onClick={(e) => {
        if (e.target === e.currentTarget) onCancel();
      }}
    >
      <div
        className="modal-dialog"
        role="dialog"
        aria-modal="true"
        aria-labelledby="stop-modal-title"
      >
        <div className="modal-head">
          <h2 id="stop-modal-title" className="modal-title">
            Halt Ticket — {ticket.linear_issue_id ?? ticket.id}
          </h2>
          <button
            type="button"
            className="btn btn-sm btn-ghost"
            onClick={onCancel}
          >
            Close
          </button>
        </div>
        <form
          onSubmit={(e) => {
            e.preventDefault();
            if (!reason.trim()) return;
            onConfirm(reason.trim());
          }}
        >
          <div className="modal-body">
            <div className="halt-warning-box" role="note">
              <div className="halt-warning-title">
                What happens if you confirm
              </div>
              <ul className="halt-warning-list">
                <li>
                  <strong>Cancels active runs</strong> on this ticket and any
                  child sub-tickets.
                </li>
                <li>
                  <strong>Blocks new runs</strong> by recording a durable halt
                  control on this ticket.
                </li>
                <li>
                  <strong>Cancelled runs stay stopped:</strong> you can click{" "}
                  <strong>Resume Ticket</strong> later to allow new runs to
                  start.
                </li>
              </ul>
            </div>
            {error ? (
              <div className="form-error" role="alert">
                {error}
              </div>
            ) : null}
            <div className="form-field">
              <label htmlFor="stop-reason">Halt Reason</label>
              <input
                id="stop-reason"
                className="field-input inbox-field-control"
                type="text"
                value={reason}
                onChange={(e) => setReason(e.target.value)}
                required
                autoFocus
              />
            </div>
          </div>
          <div className="modal-footer">
            <button type="button" className="inbox-btn" onClick={onCancel}>
              Cancel
            </button>
            <button
              type="submit"
              className="inbox-btn proj-btn-danger"
              disabled={pending || !reason.trim()}
            >
              {pending ? "Halting..." : "Confirm Halt Ticket"}
            </button>
          </div>
        </form>
      </div>
    </div>
  );
}
