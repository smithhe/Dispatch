import type { UseQueryResult } from "@tanstack/react-query";
import { ApiError } from "../../../api/client";
import type { ChatTurnDiffResponse } from "../../../types";

export function UnifiedDiffViewer({ diff }: { diff: string }) {
  if (!diff.trim()) {
    return (
      <div className="chat-diff-empty">
        No file changes recorded in this turn.
      </div>
    );
  }
  const lines = diff.replace(/\r\n/g, "\n").split("\n");
  return (
    <div className="chat-diff-code" role="region" aria-label="Unified diff">
      {lines.map((line, idx) => {
        let cls = "chat-diff-line";
        if (line.startsWith("+") && !line.startsWith("+++")) {
          cls += " is-add";
        } else if (line.startsWith("-") && !line.startsWith("---")) {
          cls += " is-del";
        } else if (line.startsWith("@@")) {
          cls += " is-hunk";
        }
        return (
          <div key={idx} className={cls}>
            {line || " "}
          </div>
        );
      })}
    </div>
  );
}

export function ChatRollbackConfirmBar({
  isPending,
  onCancel,
  onConfirm,
}: {
  isPending: boolean;
  onCancel: () => void;
  onConfirm: () => void;
}) {
  return (
    <div
      className="chat-rollback-confirm"
      role="alertdialog"
      aria-label="Confirm checkpoint rollback"
    >
      <div className="chat-rollback-copy">
        <strong>Roll back session worktree to checkpoint?</strong>
        <span>
          This restores files in the session worktree to the selected turn
          checkpoint. Subsequent edits in the worktree will be reverted.
        </span>
      </div>
      <div className="chat-rollback-actions">
        <button
          type="button"
          className="btn btn-sm btn-ghost"
          disabled={isPending}
          onClick={onCancel}
        >
          Cancel
        </button>
        <button
          type="button"
          className="inbox-btn inbox-btn-warning roster-btn-sm"
          disabled={isPending}
          onClick={onConfirm}
        >
          {isPending ? "Rolling back..." : "Confirm Rollback"}
        </button>
      </div>
    </div>
  );
}

export function ChatCheckpointDiffPanel({
  diffQuery,
  onClose,
}: {
  diffQuery: UseQueryResult<ChatTurnDiffResponse>;
  onClose: () => void;
}) {
  return (
    <section className="chat-diff-panel" aria-label="Checkpoint diff viewer">
      <div className="chat-diff-head">
        <div className="chat-diff-title-group">
          <strong>Checkpoint Diff</strong>
          {diffQuery.data ? (
            <>
              <code className="mono-ref">{diffQuery.data.checkpoint_ref}</code>
              {diffQuery.data.stat ? (
                <span className="chat-diff-stat">{diffQuery.data.stat}</span>
              ) : null}
              {diffQuery.data.redaction_applied ? (
                <span className="pill">Redacted</span>
              ) : null}
              {diffQuery.data.truncated ? (
                <span className="pill pill-blocked">Truncated</span>
              ) : null}
            </>
          ) : null}
        </div>
        <button
          type="button"
          className="btn btn-sm btn-ghost"
          onClick={onClose}
        >
          Close Diff
        </button>
      </div>
      <div className="chat-diff-body">
        {diffQuery.isLoading ? (
          <div className="chat-diff-empty">Loading diff...</div>
        ) : diffQuery.isError ? (
          <div className="form-error" role="alert">
            {diffQuery.error instanceof ApiError
              ? diffQuery.error.message
              : "Failed to load checkpoint diff."}
          </div>
        ) : diffQuery.data ? (
          <UnifiedDiffViewer diff={diffQuery.data.unified_diff} />
        ) : null}
      </div>
    </section>
  );
}
