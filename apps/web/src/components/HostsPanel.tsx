import { useEffect, useMemo, useRef, useState, type FormEvent } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Link } from "@tanstack/react-router";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import { formatRelativeTime } from "../lib/format";
import type {
  CreateHostPairingTokenResponse,
  HostItem,
  InstalledRuntimesSummary,
  OwnerAgentDetail,
  UpdateHostRequest,
} from "../types";

const MAX_HOST_CONCURRENT_RUNS = 64;

export function formatRuntimeChips(
  runtimes: InstalledRuntimesSummary,
): Array<{ key: string; label: string; installed: boolean }> {
  return [
    { key: "codex", label: "Codex", installed: Boolean(runtimes.codex) },
    {
      key: "antigravity",
      label: "Antigravity",
      installed: Boolean(runtimes.antigravity),
    },
    {
      key: "cursor_cloud",
      label: "Cursor",
      installed: Boolean(runtimes.cursor_cloud),
    },
  ];
}

function formatCountdown(expiresAtIso: string, nowMs: number): string {
  const target = Date.parse(expiresAtIso);
  if (Number.isNaN(target)) return "";
  const remainingSecs = Math.max(0, Math.floor((target - nowMs) / 1000));
  if (remainingSecs === 0) return "Expired";
  const mins = Math.floor(remainingSecs / 60);
  const secs = remainingSecs % 60;
  return `${mins}:${secs.toString().padStart(2, "0")}`;
}

interface HostCardProps {
  host: HostItem;
  needsAuth: OwnerAgentDetail[];
  highlighted?: boolean;
  onMutated: () => void;
}

function HostCard({ host, needsAuth, highlighted, onMutated }: HostCardProps) {
  const api = useWorkspaceApi();
  const [renaming, setRenaming] = useState(false);
  const [nameDraft, setNameDraft] = useState(host.name);
  const [limitDraft, setLimitDraft] = useState(
    host.max_concurrent_runs != null ? String(host.max_concurrent_runs) : "",
  );
  const [confirmUnlink, setConfirmUnlink] = useState(false);
  const [actionError, setActionError] = useState<string | null>(null);

  useEffect(() => {
    setNameDraft(host.name);
  }, [host.name]);

  useEffect(() => {
    setLimitDraft(
      host.max_concurrent_runs != null ? String(host.max_concurrent_runs) : "",
    );
  }, [host.max_concurrent_runs]);

  const renameMutation = useMutation({
    mutationFn: (name: string) => api.updateHost(host.id, { name }),
    onSuccess: () => {
      setRenaming(false);
      setActionError(null);
      onMutated();
    },
    onError: (err) => {
      setActionError(
        err instanceof ApiError ? err.message : "Failed to rename host.",
      );
    },
  });

  const concurrencyMutation = useMutation({
    mutationFn: (body: UpdateHostRequest) => api.updateHost(host.id, body),
    onSuccess: (updated) => {
      setActionError(null);
      setLimitDraft(
        updated.max_concurrent_runs != null
          ? String(updated.max_concurrent_runs)
          : "",
      );
      onMutated();
    },
    onError: (err) => {
      setActionError(
        err instanceof ApiError
          ? err.message
          : "Failed to update concurrency limit.",
      );
    },
  });

  const unlinkMutation = useMutation({
    mutationFn: () => api.unlinkHost(host.id),
    onSuccess: () => {
      setConfirmUnlink(false);
      setActionError(null);
      onMutated();
    },
    onError: (err) => {
      setActionError(
        err instanceof ApiError ? err.message : "Failed to unlink host.",
      );
    },
  });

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

  function handleRenameSubmit(e: FormEvent) {
    e.preventDefault();
    const trimmed = nameDraft.trim();
    if (!trimmed) {
      setActionError("Host name cannot be empty.");
      return;
    }
    setActionError(null);
    renameMutation.mutate(trimmed);
  }

  function handleConcurrencySubmit(e: FormEvent) {
    e.preventDefault();
    const trimmed = limitDraft.trim();
    if (trimmed === "") {
      setActionError(null);
      concurrencyMutation.mutate({ clear_max_concurrent_runs: true });
      return;
    }
    if (!/^\d+$/.test(trimmed)) {
      setActionError(
        `Max concurrent agents must be a whole number between 1 and ${MAX_HOST_CONCURRENT_RUNS}.`,
      );
      return;
    }
    const parsed = Number.parseInt(trimmed, 10);
    if (
      !Number.isSafeInteger(parsed) ||
      parsed < 1 ||
      parsed > MAX_HOST_CONCURRENT_RUNS
    ) {
      setActionError(
        `Max concurrent agents must be between 1 and ${MAX_HOST_CONCURRENT_RUNS}.`,
      );
      return;
    }
    setActionError(null);
    concurrencyMutation.mutate({ max_concurrent_runs: parsed });
  }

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
        {isLocal ? (
          <>
            <span className="pref-toggle-hint">Built-in control plane host</span>
            {hasLimit ? (
              <div className="provider-card-actions">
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
              </div>
            ) : null}
          </>
        ) : renaming ? (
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
        ) : confirmUnlink ? (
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
          </div>
        )}
      </footer>
    </article>
  );
}

interface LinkRemoteHostModalProps {
  existingHostIds: Set<string>;
  hosts: HostItem[];
  onClose: () => void;
  onDetectedNewHost: (hostId: string) => void;
}

function LinkRemoteHostModal({
  existingHostIds,
  hosts,
  onClose,
  onDetectedNewHost,
}: LinkRemoteHostModalProps) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();

  const [labelDraft, setLabelDraft] = useState("");
  const [pairing, setPairing] = useState<CreateHostPairingTokenResponse | null>(
    null,
  );
  const [pairingError, setPairingError] = useState<string | null>(null);
  const [copiedCmd, setCopiedCmd] = useState(false);
  const [copyError, setCopyError] = useState<string | null>(null);
  const [nowMs, setNowMs] = useState(() => Date.now());
  const copyTimerRef = useRef<number | null>(null);

  const newlyLinkedHost = useMemo(() => {
    if (!pairing) return null;
    return (
      hosts.find(
        (h) =>
          h.kind === "remote" &&
          !existingHostIds.has(h.id) &&
          h.connection_status === "online",
      ) ?? null
    );
  }, [existingHostIds, hosts, pairing]);

  useEffect(() => {
    if (newlyLinkedHost) {
      onDetectedNewHost(newlyLinkedHost.id);
    }
  }, [newlyLinkedHost, onDetectedNewHost]);

  useEffect(() => {
    return () => {
      if (copyTimerRef.current !== null) {
        window.clearTimeout(copyTimerRef.current);
      }
    };
  }, []);

  useEffect(() => {
    function onKeyDown(e: KeyboardEvent) {
      if (e.key === "Escape") {
        e.preventDefault();
        onClose();
      }
    }
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [onClose]);

  const isExpired = useMemo(() => {
    if (!pairing) return false;
    const target = Date.parse(pairing.expires_at);
    return !Number.isNaN(target) && target <= nowMs;
  }, [nowMs, pairing]);

  // Countdown tick + live host detection poll while waiting for the new host to connect.
  useEffect(() => {
    if (!pairing || newlyLinkedHost || isExpired) return;
    const tickId = window.setInterval(() => setNowMs(Date.now()), 1000);
    const pollId = window.setInterval(() => {
      void queryClient.invalidateQueries({ queryKey: ["hosts"] });
    }, 2000);
    return () => {
      window.clearInterval(tickId);
      window.clearInterval(pollId);
    };
  }, [isExpired, newlyLinkedHost, pairing, queryClient]);

  const createTokenMutation = useMutation({
    mutationFn: () =>
      api.createHostPairingToken({
        label: labelDraft.trim() || undefined,
      }),
    onSuccess: (resp) => {
      setPairing(resp);
      setPairingError(null);
      setCopiedCmd(false);
      setCopyError(null);
      setNowMs(Date.now());
    },
    onError: (err) => {
      setPairingError(
        err instanceof ApiError
          ? err.message
          : "Unable to generate pairing token.",
      );
    },
  });

  async function handleCopyCommand() {
    if (!pairing) return;
    setCopyError(null);
    try {
      await navigator.clipboard.writeText(pairing.command);
      setCopiedCmd(true);
      if (copyTimerRef.current !== null) {
        window.clearTimeout(copyTimerRef.current);
      }
      copyTimerRef.current = window.setTimeout(() => setCopiedCmd(false), 1800);
    } catch {
      setCopyError("Clipboard access unavailable — select and copy the command.");
    }
  }

  return (
    <div className="modal-backdrop" role="presentation">
      <div
        className="modal-dialog"
        role="dialog"
        aria-modal="true"
        aria-labelledby="link-remote-host-title"
      >
        <div className="modal-head">
          <h2 id="link-remote-host-title" className="modal-title">
            Link Remote Host
          </h2>
          <button
            type="button"
            className="btn btn-sm btn-ghost"
            onClick={onClose}
          >
            Close
          </button>
        </div>

        <div className="modal-body">
          {newlyLinkedHost ? (
            <div className="success-banner" role="status">
              <span>
                <strong>{newlyLinkedHost.name}</strong> is now linked and online!
                You can assign agents to this host and authenticate each
                agent&apos;s harness directly in Agent Settings.
              </span>
            </div>
          ) : !pairing ? (
            <form
              onSubmit={(e) => {
                e.preventDefault();
                createTokenMutation.mutate();
              }}
            >
              <p className="view-subtitle">
                Run <code>dispatch-host</code> on a remote machine to connect
                back to Dispatch over an authenticated outbound WebSocket tunnel
                with zero inbound ports required.
              </p>
              <div className="form-field">
                <label htmlFor="pairing-host-name">
                  Host name (optional)
                </label>
                <input
                  id="pairing-host-name"
                  className="field-input inbox-field-control"
                  value={labelDraft}
                  onChange={(e) => setLabelDraft(e.target.value)}
                  placeholder="e.g. Build Box, macOS Studio, GPU Worker"
                  maxLength={80}
                />
              </div>
              {pairingError ? (
                <div className="form-error" role="alert">
                  {pairingError}
                </div>
              ) : null}
              <div className="modal-footer">
                <button
                  type="button"
                  className="inbox-btn"
                  onClick={onClose}
                >
                  Cancel
                </button>
                <button
                  type="submit"
                  className="inbox-btn inbox-btn-primary"
                  disabled={createTokenMutation.isPending}
                >
                  {createTokenMutation.isPending
                    ? "Generating..."
                    : "Generate Pairing Command"}
                </button>
              </div>
            </form>
          ) : (
            <>
              <p className="view-subtitle">
                Run this one-time command on your remote host. Credentials stay
                strictly local to that machine — CLI OAuth tokens never leave
                the host.
              </p>

              <div className="host-pairing-cmd-box">
                <div className="host-pairing-cmd-head">
                  <span className="provider-device-code-label">
                    One-time pairing command
                  </span>
                  <span className="provider-verified-meta">
                    {isExpired
                      ? "Token expired — regenerate to continue"
                      : `Expires in ${formatCountdown(pairing.expires_at, nowMs)}`}
                  </span>
                </div>
                <pre className="host-pairing-cmd-pre">{pairing.command}</pre>
                <div className="provider-auth-url-actions">
                  <button
                    type="button"
                    className="inbox-btn inbox-btn-primary roster-btn-sm"
                    disabled={isExpired}
                    onClick={() => void handleCopyCommand()}
                  >
                    {copiedCmd ? "Copied!" : "Copy Command"}
                  </button>
                  <button
                    type="button"
                    className="inbox-btn roster-btn-sm"
                    disabled={createTokenMutation.isPending}
                    onClick={() => createTokenMutation.mutate()}
                  >
                    Regenerate Token
                  </button>
                </div>
              </div>

              {pairingError ? (
                <div className="form-error" role="alert">
                  {pairingError}
                </div>
              ) : null}

              {copyError ? (
                <div className="form-error" role="alert">
                  {copyError}
                </div>
              ) : null}

              {!isExpired ? (
                <div className="provider-auth-loading" role="status">
                  <span className="provider-auth-spinner" aria-hidden="true" />
                  <span>Waiting for remote host to connect...</span>
                </div>
              ) : null}
            </>
          )}
        </div>

        {pairing || newlyLinkedHost ? (
          <div className="modal-footer">
            <button
              type="button"
              className="inbox-btn inbox-btn-primary"
              onClick={onClose}
            >
              Done
            </button>
          </div>
        ) : null}
      </div>
    </div>
  );
}

export function HostsPanel() {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();
  const [linkModalOpen, setLinkModalOpen] = useState(false);
  const [baselineHostIds, setBaselineHostIds] = useState<Set<string>>(
    () => new Set(),
  );
  const [highlightedHostId, setHighlightedHostId] = useState<string | null>(
    null,
  );

  const hostsQuery = useQuery({
    queryKey: ["hosts"],
    queryFn: ({ signal }) => api.listHosts(undefined, signal),
    staleTime: 4_000,
    refetchInterval: 5_000,
    retry: false,
  });

  const roster = useQuery({
    queryKey: ["agents-teams"],
    queryFn: ({ signal }) => api.listAgentsAndTeams(undefined, signal),
    staleTime: 15_000,
    retry: false,
  });

  const refreshHosts = () => {
    void queryClient.invalidateQueries({ queryKey: ["hosts"] });
    void queryClient.invalidateQueries({ queryKey: ["agents-teams"] });
  };

  if (hostsQuery.isLoading && !hostsQuery.data) {
    return (
      <section className="inbox-empty-card">
        <p className="inbox-empty-sub">Loading linked hosts...</p>
      </section>
    );
  }

  if (hostsQuery.isError && !hostsQuery.data) {
    return (
      <div className="offline-banner" role="status">
        <span>
          {hostsQuery.error instanceof ApiError &&
          hostsQuery.error.status === 401
            ? "Owner sign-in is required to manage hosts."
            : "Unable to load hosts from dispatch-server."}
        </span>
        <button
          type="button"
          className="btn btn-sm"
          onClick={() => void hostsQuery.refetch()}
        >
          Retry
        </button>
      </div>
    );
  }

  const hosts = hostsQuery.data?.hosts ?? [];

  return (
    <div className="settings-stack" role="tabpanel" aria-label="Linked Hosts">
      <div className="providers-intro-row">
        <p className="pref-toggle-hint">
          Manage the control plane&apos;s Local Host and remote work machines
          linked via <code>dispatch-host</code>. Authenticate each agent&apos;s
          single harness inside <strong>Agents &amp; Teams → Configure</strong>—
          CLI credentials never leave their host machine.
        </p>
        <button
          type="button"
          className="inbox-btn inbox-btn-primary roster-btn-sm"
          onClick={() => {
            setBaselineHostIds(new Set(hosts.map((h) => h.id)));
            setLinkModalOpen(true);
          }}
        >
          + Link Remote Host
        </button>
      </div>

      <div className="hosts-grid">
        {hosts.map((host) => (
          <HostCard
            key={host.id}
            host={host}
            needsAuth={
              roster.data?.agents.filter(
                (agent) =>
                  (agent.host_id ?? "host_local") === host.id &&
                  agent.harness_auth_status === "auth_required",
              ) ?? []
            }
            highlighted={highlightedHostId === host.id}
            onMutated={refreshHosts}
          />
        ))}
      </div>

      {linkModalOpen ? (
        <LinkRemoteHostModal
          existingHostIds={baselineHostIds}
          hosts={hosts}
          onDetectedNewHost={(hostId) => setHighlightedHostId(hostId)}
          onClose={() => {
            setLinkModalOpen(false);
            refreshHosts();
          }}
        />
      ) : null}
    </div>
  );
}
