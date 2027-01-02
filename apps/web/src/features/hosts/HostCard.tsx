import { Link } from "@tanstack/react-router";
import { formatRelativeTime } from "../../lib/format";
import type { HostItem, OwnerAgentDetail } from "../../types";
import { formatRuntimeChips } from "./hostPresentation";
import { MAX_HOST_CONCURRENT_RUNS, useHostCardActions } from "./useHostCardActions";

interface HostCardProps {
  host: HostItem;
  needsAuth: OwnerAgentDetail[];
  highlighted?: boolean;
  onMutated: () => void;
}

export function HostCard({
  host,
  needsAuth,
  highlighted,
  onMutated,
}: HostCardProps) {
  const {
    renaming,
    setRenaming,
    nameDraft,
    setNameDraft,
    limitDraft,
    setLimitDraft,
    confirmUnlink,
    setConfirmUnlink,
    actionError,
    setActionError,
    renameMutation,
    concurrencyMutation,
    unlinkMutation,
    handleRenameSubmit,
    handleConcurrencySubmit,
  } = useHostCardActions(host, onMutated);

  const isLocal = host.kind === "local";
  const isOnline = host.connection_status === "online";
  const runtimeChips = formatRuntimeChips(host.installed_runtimes).filter(
    (chip) => chip.installed,
  );
  const activeRuns = host.active_runs ?? 0;
  const queuedRuns = host.queued_runs ?? 0;
  const hasLimit =
    typeof host.max_concurrent_runs === "number" &&
    host.max_concurrent_runs >= 1;
  const concurrencyStatusLabel =
    activeRuns > 0 || queuedRuns > 0
      ? `${activeRuns}${hasLimit ? ` / ${host.max_concurrent_runs}` : ""} running${queuedRuns > 0 ? ` · ${queuedRuns} queued` : ""}`
      : hasLimit
        ? `Limit: ${host.max_concurrent_runs} concurrent`
        : "Unlimited";
  const limitInputId = `host-max-concurrent-${host.id}`;

  return (
    <article
      className={`settings-card host-card${highlighted ? " is-highlighted" : ""}`}
      aria-label={`Host ${host.name}`}
    >
      <div className="settings-card-head">
        <div className="provider-card-title-group">
          <div className="host-card-title-row">
            <h3 className="settings-card-title">{host.name}</h3>
            {isLocal ? (
              <span className="roster-runtime-tag">Control Plane · Local</span>
            ) : (
              <span className="roster-runtime-tag">Linked Remote</span>
            )}
          </div>
          <span className="provider-mode-caption">
            {isLocal
              ? "Built-in host for the local housekeeping / CEO agent running on dispatch-server."
              : [
                  host.hostname,
                  host.os && host.arch ? `${host.os}/${host.arch}` : host.os,
                  host.daemon_version ? `v${host.daemon_version}` : null,
                ]
                  .filter(Boolean)
                  .join(" · ") || "Remote dispatch-host daemon"}
          </span>
        </div>

        <span className={isOnline ? "pill pill-done" : "pill pill-stopped"}>
          {isOnline ? "Online" : "Offline"}
        </span>
      </div>

      <div className="provider-meta-row">
        <span className="provider-account-hint">
          {host.assigned_agent_count}{" "}
          {host.assigned_agent_count === 1 ? "agent" : "agents"} assigned
        </span>
        {host.last_seen_at ? (
          <span className="provider-verified-meta">
            {isOnline ? "Active" : "Last seen"}{" "}
            {formatRelativeTime(host.last_seen_at)}
          </span>
        ) : null}
        <span className="roster-spec-mono" title="Host ID">
          {host.id}
        </span>
      </div>

      <section
        className="host-harnesses"
        aria-label={`Available Harnesses on ${host.name}`}
      >
        <h4 className="host-concurrency-label">Available Harnesses</h4>
        {runtimeChips.length ? (
          <div className="provider-cap-chips">
            {runtimeChips.map((chip) => (
              <span key={chip.key} className="provider-cap-chip is-supported">
                {chip.label}
              </span>
            ))}
          </div>
        ) : (
          <span className="pref-toggle-hint">
            No harnesses detected on this host
          </span>
        )}
      </section>

      {isOnline && needsAuth.length > 0 && (
        <div className="provider-card-actions">
          <span className="pref-toggle-hint">Sign-in required</span>
          {needsAuth.map((agent) => (
            <Link
              key={agent.id}
              className="roster-inline-link"
              to="/agents"
              search={{ configure: agent.id }}
            >
              Configure {agent.name}
            </Link>
          ))}
        </div>
      )}

      <form
        className="host-concurrency-row"
        onSubmit={handleConcurrencySubmit}
        noValidate
      >
        <div className="host-concurrency-head">
          <label htmlFor={limitInputId} className="host-concurrency-label">
            Max Concurrent Agents
          </label>
          <span className="host-concurrency-status">
            {concurrencyStatusLabel}
          </span>
        </div>
        <div className="host-concurrency-controls">
          <input
            id={limitInputId}
            type="number"
            min={1}
            max={MAX_HOST_CONCURRENT_RUNS}
            step={1}
            placeholder="Unlimited"
            className="field-input inbox-field-control host-concurrency-input"
            aria-label={`Max Concurrent Agents for ${host.name}`}
            value={limitDraft}
            onChange={(e) => setLimitDraft(e.target.value)}
            disabled={concurrencyMutation.isPending}
          />
          <button
            type="submit"
            className="inbox-btn inbox-btn-primary roster-btn-sm"
            disabled={concurrencyMutation.isPending}
          >
            {concurrencyMutation.isPending ? "Saving..." : "Save Limit"}
          </button>
        </div>
      </form>

      {actionError ? (
        <div className="form-error" role="alert">
          {actionError}
        </div>
      ) : null}

      <footer className="host-card-footer">
        {renaming ? (
          <form className="host-rename-form" onSubmit={handleRenameSubmit}>
            <input
              type="text"
              className="field-input inbox-field-control"
              aria-label={`Rename host ${host.name}`}
              value={nameDraft}
              onChange={(e) => setNameDraft(e.target.value)}
              maxLength={80}
            />
            <button
              type="submit"
              className="inbox-btn inbox-btn-primary roster-btn-sm"
              disabled={renameMutation.isPending}
            >
              {renameMutation.isPending ? "Saving..." : "Save"}
            </button>
            <button
              type="button"
              className="inbox-btn roster-btn-sm"
              onClick={() => {
                setRenaming(false);
                setNameDraft(host.name);
                setActionError(null);
              }}
            >
              Cancel
            </button>
          </form>
        ) : !isLocal && confirmUnlink ? (
          <div
            className="host-unlink-confirm"
            role="region"
            aria-label="Confirm unlink host"
          >
            <span className="pref-toggle-hint">
              Revoke <strong>{host.name}</strong> and disconnect its tunnel
              immediately?
            </span>
            <div className="provider-card-actions">
              <button
                type="button"
                className="inbox-btn inbox-btn-warning roster-btn-sm"
                disabled={unlinkMutation.isPending}
                onClick={() => unlinkMutation.mutate()}
              >
                {unlinkMutation.isPending ? "Unlinking..." : "Confirm Unlink"}
              </button>
              <button
                type="button"
                className="inbox-btn roster-btn-sm"
                disabled={unlinkMutation.isPending}
                onClick={() => {
                  setConfirmUnlink(false);
                  setActionError(null);
                }}
              >
                Cancel
              </button>
            </div>
          </div>
        ) : (
          <div className="provider-card-actions">
            <button
              type="button"
              className="inbox-btn roster-btn-sm"
              onClick={() => {
                setActionError(null);
                setRenaming(true);
              }}
            >
              Rename
            </button>
            {hasLimit ? (
              <button
                type="button"
                className="inbox-btn roster-btn-sm"
                disabled={concurrencyMutation.isPending}
                onClick={() => {
                  setActionError(null);
                  concurrencyMutation.mutate({
                    clear_max_concurrent_runs: true,
                  });
                }}
              >
                Unlimited
              </button>
            ) : null}
            {!isLocal ? (
              <button
                type="button"
                className="inbox-btn roster-btn-sm"
                onClick={() => {
                  setActionError(null);
                  setConfirmUnlink(true);
                }}
              >
                Unlink / Revoke
              </button>
            ) : null}
          </div>
        )}
      </footer>
    </article>
  );
}
