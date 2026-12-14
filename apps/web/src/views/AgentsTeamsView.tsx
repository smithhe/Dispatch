import { useEffect, useRef, useState, type FormEvent } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import { formatRelativeTime, formatRuntimeLabel } from "../lib/format";
import {
  ALL_RUNTIMES,
  type OwnerAgentDetail,
  type OwnerAgentStatus,
  type RotateAgentTokenResponse,
  type RosterChangeAction,
  type RuntimeKind,
} from "../types";

function presenceBadgeClass(presence: OwnerAgentDetail["presence"]): string {
  switch (presence) {
    case "busy":
      return "pill pill-running";
    case "idle":
      return "pill pill-done";
    case "offline":
      return "pill";
  }
}

export function AgentsTeamsView() {
  const api = useWorkspaceApi();
  const navigate = useNavigate();
  const queryClient = useQueryClient();

  const agentsQuery = useQuery({
    queryKey: ["agents-teams"],
    queryFn: ({ signal }) => api.listAgentsAndTeams(undefined, signal),
    staleTime: 15_000,
    retry: false,
  });

  // Inline runtime config editor state
  const [editingAgentId, setEditingAgentId] = useState<string | null>(null);
  const [editRuntime, setEditRuntime] = useState<RuntimeKind>("codex");
  const [editHostId, setEditHostId] = useState<string>("");
  const [editAvailability, setEditAvailability] =
    useState<OwnerAgentStatus>("active");
  const [editModel, setEditModel] = useState<string>("");
  const [editProfile, setEditProfile] = useState<string>("");
  const [editError, setEditError] = useState<string | null>(null);
  const editingAgentIdRef = useRef<string | null>(null);
  const editingSessionRef = useRef(0);

  // Rotate Worker Token one-time secret modal state (explicitly cleared on close & unmount!)
  const [rotateTarget, setRotateTarget] = useState<OwnerAgentDetail | null>(
    null,
  );
  const [rotateLabel, setRotateLabel] = useState<string>("");
  const [rotateTtlHours, setRotateTtlHours] = useState<string>("24");
  const [rotatedToken, setRotatedToken] =
    useState<RotateAgentTokenResponse | null>(null);
  const [copied, setCopied] = useState(false);
  const [clipboardError, setClipboardError] = useState<string | null>(null);
  const [rotateError, setRotateError] = useState<string | null>(null);
  const rotateSessionRef = useRef(0);
  const rotateTargetAgentIdRef = useRef<string | null>(null);

  // Roster Change Request modal state
  const [rosterModalOpen, setRosterModalOpen] = useState(false);
  const [rosterAction, setRosterAction] = useState<RosterChangeAction>("hire");
  const [rosterTargetAgentId, setRosterTargetAgentId] = useState<string>("");
  const [rosterProposedName, setRosterProposedName] = useState<string>("");
  const [rosterProposedRole, setRosterProposedRole] = useState<string>("");
  const [rosterTargetTeamId, setRosterTargetTeamId] = useState<string>("");
  const [rosterRuntime, setRosterRuntime] = useState<RuntimeKind>("codex");
  const [rosterJustification, setRosterJustification] = useState<string>("");
  const [rosterError, setRosterError] = useState<string | null>(null);
  const [rosterBanner, setRosterBanner] = useState<{
    cardId: string;
    title: string;
  } | null>(null);
  const rosterSessionRef = useRef(0);

  function openRotateModal(agent: OwnerAgentDetail) {
    rotateSessionRef.current += 1;
    rotateTargetAgentIdRef.current = agent.id;
    rotateTokenMutation.reset();
    setRotateTarget(agent);
    setRotatedToken(null);
    setRotateError(null);
    setClipboardError(null);
    setRotateLabel("");
    setRotateTtlHours("24");
    setCopied(false);
  }

  function closeRotateModal() {
    rotateSessionRef.current += 1;
    rotateTargetAgentIdRef.current = null;
    rotateTokenMutation.reset();
    setRotateTarget(null);
    setRotatedToken(null);
    setRotateLabel("");
    setRotateTtlHours("24");
    setRotateError(null);
    setClipboardError(null);
    setCopied(false);
  }

  function closeRosterModal() {
    rosterSessionRef.current += 1;
    setRosterModalOpen(false);
    setRosterError(null);
  }

  function startEditing(agent: OwnerAgentDetail) {
    editingSessionRef.current += 1;
    editingAgentIdRef.current = agent.id;
    setEditingAgentId(agent.id);
    setEditRuntime(agent.runtime);
    setEditHostId(agent.host_id ?? "");
    setEditAvailability(agent.status);
    setEditModel(agent.model ?? "");
    setEditProfile(agent.profile ?? "");
    setEditError(null);
  }

  function cancelEditing() {
    editingSessionRef.current += 1;
    editingAgentIdRef.current = null;
    setEditingAgentId(null);
    setEditError(null);
  }

  const updateAgentMutation = useMutation({
    mutationFn: (payload: {
      agent: OwnerAgentDetail;
      sessionId: number;
      runtime_kind: RuntimeKind;
      host_id?: string;
      clear_host_id: boolean;
      availability: OwnerAgentStatus;
      model?: string;
      clear_model: boolean;
      profile?: string;
      clear_profile: boolean;
    }) =>
      api.updateAgentConfig(payload.agent.id, {
        runtime_kind: payload.runtime_kind,
        host_id: payload.host_id,
        clear_host_id: payload.clear_host_id,
        availability: payload.availability,
        model: payload.model,
        clear_model: payload.clear_model,
        profile: payload.profile,
        clear_profile: payload.clear_profile,
      }),
    onSuccess: (_res, variables) => {
      if (
        editingSessionRef.current === variables.sessionId &&
        editingAgentIdRef.current === variables.agent.id
      ) {
        editingAgentIdRef.current = null;
        setEditingAgentId(null);
        setEditError(null);
      }
      void queryClient.invalidateQueries({ queryKey: ["agents-teams"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
    },
    onError: (err, variables) => {
      if (
        editingSessionRef.current !== variables.sessionId ||
        editingAgentIdRef.current !== variables.agent.id
      ) {
        return;
      }
      setEditError(
        err instanceof ApiError
          ? err.message
          : "Failed to save agent configuration.",
      );
    },
  });

  const rotateTokenMutation = useMutation({
    gcTime: 0,
    mutationFn: (payload: {
      agent: OwnerAgentDetail;
      sessionId: number;
      label?: string;
      ttlSecs: number;
    }) =>
      api.rotateAgentToken(payload.agent.id, {
        label: payload.label,
        ttl_secs: payload.ttlSecs,
      }),
    onSuccess: (res, variables) => {
      void queryClient.invalidateQueries({ queryKey: ["agents-teams"] });
      if (
        rotateSessionRef.current !== variables.sessionId ||
        rotateTargetAgentIdRef.current !== variables.agent.id
      ) {
        return;
      }
      setRotateError(null);
      setClipboardError(null);
      setRotatedToken(res);
      setCopied(false);
    },
    onError: (err, variables) => {
      if (
        rotateSessionRef.current !== variables.sessionId ||
        rotateTargetAgentIdRef.current !== variables.agent.id
      ) {
        return;
      }
      setRotateError(
        err instanceof ApiError
          ? err.message
          : "Unable to rotate worker token.",
      );
    },
  });

  const rotateResetRef = useRef(rotateTokenMutation.reset);
  rotateResetRef.current = rotateTokenMutation.reset;

  // Ensure any raw rotated bearer token and in-flight modal session are scrubbed on unmount.
  useEffect(() => {
    return () => {
      rotateSessionRef.current += 1;
      rotateTargetAgentIdRef.current = null;
      editingSessionRef.current += 1;
      editingAgentIdRef.current = null;
      rosterSessionRef.current += 1;
      rotateResetRef.current();
    };
  }, []);

  // Allow Escape key to dismiss active modals cleanly (clearing one-time token secrets).
  useEffect(() => {
    if (!rotateTarget && !rosterModalOpen) return;
    function onKeyDown(event: KeyboardEvent) {
      if (event.key !== "Escape" || event.defaultPrevented) {
        return;
      }
      event.preventDefault();
      if (rotateTarget) {
        closeRotateModal();
      } else if (rosterModalOpen) {
        closeRosterModal();
      }
    }
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [rotateTarget, rosterModalOpen]);

  const rosterMutation = useMutation({
    mutationFn: (payload: {
      sessionId: number;
      body: Parameters<typeof api.createRosterRequest>[0];
    }) => api.createRosterRequest(payload.body),
    onSuccess: (res, variables) => {
      if (rosterSessionRef.current === variables.sessionId) {
        setRosterModalOpen(false);
        setRosterError(null);
        setRosterJustification("");
        setRosterProposedName("");
        setRosterProposedRole("");
      }
      setRosterBanner({
        cardId: res.decision_card.id,
        title: res.decision_card.title,
      });
      void queryClient.invalidateQueries({ queryKey: ["inbox"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
    },
    onError: (err, variables) => {
      if (rosterSessionRef.current !== variables.sessionId) {
        return;
      }
      setRosterError(
        err instanceof ApiError
          ? err.message
          : "Failed to submit roster change request.",
      );
    },
  });

  function handleRotateSubmit(event: FormEvent) {
    event.preventDefault();
    if (!rotateTarget || rotateTokenMutation.isPending) return;
    setRotateError(null);
    const trimmedTtl = rotateTtlHours.trim();
    const hours = Number(trimmedTtl);
    if (
      !trimmedTtl ||
      !Number.isFinite(hours) ||
      hours < 1 ||
      hours > 720
    ) {
      setRotateError("TTL must be a number between 1 and 720 hours.");
      return;
    }
    rotateTokenMutation.mutate({
      agent: rotateTarget,
      sessionId: rotateSessionRef.current,
      label: rotateLabel.trim() || undefined,
      ttlSecs: Math.round(hours * 3600),
    });
  }

  function handleRosterSubmit(event: FormEvent) {
    event.preventDefault();
    setRosterError(null);
    if (!rosterJustification.trim()) {
      setRosterError("Provide a justification for this roster change.");
      return;
    }
    if (rosterAction === "hire" && !rosterProposedName.trim()) {
      setRosterError("Proposed agent name is required to hire a new agent.");
      return;
    }
    if (
      (rosterAction === "hire" || rosterAction === "promote") &&
      !rosterProposedRole.trim()
    ) {
      setRosterError("Proposed role is required.");
      return;
    }
    if (rosterAction !== "hire" && !rosterTargetAgentId) {
      setRosterError("Select a target agent.");
      return;
    }
    rosterMutation.mutate({
      sessionId: rosterSessionRef.current,
      body: {
        org_id: agentsQuery.data?.org_id,
        action: rosterAction,
        target_agent_id:
          rosterAction !== "hire" && rosterTargetAgentId
            ? rosterTargetAgentId
            : undefined,
        proposed_name:
          rosterAction === "hire" ? rosterProposedName.trim() : undefined,
        proposed_role:
          rosterAction === "hire" || rosterAction === "promote"
            ? rosterProposedRole.trim()
            : undefined,
        target_team_id:
          (rosterAction === "hire" || rosterAction === "reassign") &&
          rosterTargetTeamId
            ? rosterTargetTeamId
            : undefined,
        proposed_runtime: rosterAction === "hire" ? rosterRuntime : undefined,
        justification: rosterJustification.trim(),
      },
    });
  }

  async function handleCopyToken() {
    if (!rotatedToken) return;
    setClipboardError(null);
    try {
      await navigator.clipboard.writeText(rotatedToken.bearer_token);
      setCopied(true);
    } catch {
      setCopied(false);
      setClipboardError(
        "Unable to copy automatically. Select and copy the token from the field above.",
      );
    }
  }

  const data = agentsQuery.data;
  const agentsById = new Map((data?.agents ?? []).map((a) => [a.id, a]));

  return (
    <>
      <div className="view-header">
        <div>
          <h1 className="view-title">Agents &amp; Teams</h1>
          <p className="view-subtitle">
            Organization hierarchy, 3-runtime configuration (Antigravity, Codex,
            CursorCloud), active execution pulse, and worker token rotation
          </p>
        </div>
        <div className="pill-group">
          <button
            type="button"
            className="btn btn-primary btn-sm"
            onClick={() => {
              rosterSessionRef.current += 1;
              setRosterError(null);
              setRosterTargetTeamId(data?.teams[0]?.id ?? "");
              setRosterTargetAgentId(data?.agents[0]?.id ?? "");
              setRosterModalOpen(true);
            }}
          >
            Request Roster Change
          </button>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void agentsQuery.refetch()}
          >
            Refresh
          </button>
        </div>
      </div>

      {agentsQuery.isError && data ? (
        <div className="offline-banner" role="status">
          <span>
            Unable to refresh agent roster from dispatch-server. Showing last
            loaded data.
          </span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void agentsQuery.refetch()}
          >
            Retry
          </button>
        </div>
      ) : null}

      {rosterBanner ? (
        <div className="success-banner" role="status">
          <span>
            Roster request queued in Decision Inbox:{" "}
            <strong>{rosterBanner.title}</strong> ({rosterBanner.cardId})
          </span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void navigate({ to: "/inbox" })}
          >
            Open Inbox
          </button>
        </div>
      ) : null}

      {agentsQuery.isLoading && !data ? (
        <section className="placeholder-card">
          <p>Loading organization teams and persistent agent roster...</p>
        </section>
      ) : agentsQuery.isError && !data ? (
        <div className="offline-banner" role="status">
          <span>
            {agentsQuery.error instanceof ApiError &&
            agentsQuery.error.status === 401
              ? "Owner sign-in is required to view Agents & Teams."
              : "Unable to load agent roster from dispatch-server."}
          </span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void agentsQuery.refetch()}
          >
            Retry
          </button>
        </div>
      ) : data && data.teams.length === 0 && data.agents.length === 0 ? (
        <section className="placeholder-card">
          <h2 className="dash-card-title">No Teams or Agents Configured</h2>
          <p>
            Submit a roster change request to propose onboarding your first
            agent.
          </p>
        </section>
      ) : data ? (
        <div className="stack-lg">
          {data.teams.map((team) => {
            const teamAgents = data.agents.filter((a) => a.team_id === team.id);
            return (
              <section
                key={team.id}
                className="dash-card"
                aria-label={`Team ${team.name}`}
              >
                <div className="dash-card-head">
                  <div>
                    <h2 className="dash-card-title">
                      {team.name}{" "}
                      <span className="ticket-id">({team.key})</span>
                    </h2>
                  </div>
                  <span className="pill">{teamAgents.length} agents</span>
                </div>

                {teamAgents.length === 0 ? (
                  <div className="kanban-empty">
                    No agents assigned to this team yet.
                  </div>
                ) : (
                  <div className="roster-grid">
                    {teamAgents.map((agent) => {
                      const manager = agent.reports_to
                        ? agentsById.get(agent.reports_to)
                        : undefined;
                      const activeTokens = agent.tokens.filter((t) => t.active);
                      const isEditing = editingAgentId === agent.id;

                      return (
                        <article
                          key={agent.id}
                          className="roster-card"
                          aria-label={`Agent ${agent.name}`}
                        >
                          <div className="goal-card-head">
                            <div>
                              <div className="goal-title">{agent.name}</div>
                              <div className="goal-meta">
                                {agent.role} · <span className="ticket-id">{agent.id}</span>
                              </div>
                            </div>
                            <div className="pill-group">
                              <span className="pill pill-review">
                                {formatRuntimeLabel(agent.runtime)}
                              </span>
                              <span className={presenceBadgeClass(agent.presence)}>
                                {agent.presence}
                              </span>
                            </div>
                          </div>

                          <div className="roster-meta-list">
                            <div>
                              <strong>Availability:</strong> {agent.status}
                            </div>
                            <div>
                              <strong>Reports to:</strong>{" "}
                              {manager ? `${manager.name} (${manager.id})` : "Top-level"}
                            </div>
                            {agent.direct_report_ids.length > 0 ? (
                              <div>
                                <strong>Direct reports:</strong>{" "}
                                {agent.direct_report_ids
                                  .map(
                                    (id) => agentsById.get(id)?.name ?? id,
                                  )
                                  .join(", ")}
                              </div>
                            ) : null}
                            <div>
                              <strong>Host:</strong>{" "}
                              {agent.host_id ?? "unassigned"}
                            </div>
                            <div>
                              <strong>Model / Profile:</strong>{" "}
                              {agent.model ?? "default"} /{" "}
                              {agent.profile ?? "standard"}
                            </div>
                            <div>
                              <strong>Worker tokens:</strong>{" "}
                              {activeTokens.length} active (
                              {agent.tokens.length} total)
                            </div>
                            {agent.last_heartbeat_at ? (
                              <div>
                                <strong>Last heartbeat:</strong>{" "}
                                {formatRelativeTime(agent.last_heartbeat_at)}
                              </div>
                            ) : null}
                          </div>

                          {agent.active_execution ? (
                            <button
                              type="button"
                              className="attention-item"
                              onClick={() =>
                                void navigate({
                                  to: "/board",
                                  search: {
                                    ticket: agent.active_execution!.ticket_id,
                                  },
                                })
                              }
                            >
                              <div>
                                <div className="attention-item-title">
                                  Active: {agent.active_execution.ticket_title}
                                </div>
                                <div className="attention-item-summary">
                                  {agent.active_execution.execution_id} ·{" "}
                                  {agent.active_execution.outcome}
                                </div>
                              </div>
                              <span className="pill pill-running">Live</span>
                            </button>
                          ) : null}

                          {isEditing ? (
                            <div className="inline-editor">
                              <div className="form-row-2">
                                <div className="form-field">
                                  <label htmlFor={`rt-${agent.id}`}>
                                    Runtime
                                  </label>
                                  <select
                                    id={`rt-${agent.id}`}
                                    className="field-select"
                                    value={editRuntime}
                                    onChange={(e) =>
                                      setEditRuntime(
                                        e.target.value as RuntimeKind,
                                      )
                                    }
                                  >
                                    {ALL_RUNTIMES.map((rt) => (
                                      <option key={rt} value={rt}>
                                        {formatRuntimeLabel(rt)}
                                      </option>
                                    ))}
                                  </select>
                                </div>
                                <div className="form-field">
                                  <label htmlFor={`avail-${agent.id}`}>
                                    Availability
                                  </label>
                                  <select
                                    id={`avail-${agent.id}`}
                                    className="field-select"
                                    value={editAvailability}
                                    onChange={(e) =>
                                      setEditAvailability(
                                        e.target.value as OwnerAgentStatus,
                                      )
                                    }
                                  >
                                    <option value="active">Active</option>
                                    <option value="paused">Paused</option>
                                    <option value="disabled">Disabled</option>
                                  </select>
                                </div>
                              </div>

                              <div className="form-field">
                                <label htmlFor={`host-${agent.id}`}>
                                  Host ID (optional)
                                </label>
                                <input
                                  id={`host-${agent.id}`}
                                  className="field-input"
                                  value={editHostId}
                                  onChange={(e) =>
                                    setEditHostId(e.target.value)
                                  }
                                  placeholder="worker-host-01"
                                />
                              </div>

                              <div className="form-row-2">
                                <div className="form-field">
                                  <label htmlFor={`model-${agent.id}`}>
                                    Model
                                  </label>
                                  <input
                                    id={`model-${agent.id}`}
                                    className="field-input"
                                    value={editModel}
                                    onChange={(e) =>
                                      setEditModel(e.target.value)
                                    }
                                    placeholder="default"
                                  />
                                </div>
                                <div className="form-field">
                                  <label htmlFor={`profile-${agent.id}`}>
                                    Profile
                                  </label>
                                  <input
                                    id={`profile-${agent.id}`}
                                    className="field-input"
                                    value={editProfile}
                                    onChange={(e) =>
                                      setEditProfile(e.target.value)
                                    }
                                    placeholder="standard"
                                  />
                                </div>
                              </div>

                              {editError ? (
                                <div className="form-error" role="alert">
                                  {editError}
                                </div>
                              ) : null}

                              <div className="pill-group">
                                <button
                                  type="button"
                                  className="btn btn-primary btn-sm"
                                  disabled={updateAgentMutation.isPending}
                                  onClick={() => {
                                    const trimmedHost = editHostId.trim();
                                    const trimmedModel = editModel.trim();
                                    const trimmedProfile = editProfile.trim();
                                    updateAgentMutation.mutate({
                                      agent,
                                      sessionId: editingSessionRef.current,
                                      runtime_kind: editRuntime,
                                      host_id:
                                        trimmedHost.length > 0
                                          ? trimmedHost
                                          : undefined,
                                      clear_host_id:
                                        trimmedHost.length === 0 &&
                                        Boolean(agent.host_id),
                                      availability: editAvailability,
                                      model:
                                        trimmedModel.length > 0
                                          ? trimmedModel
                                          : undefined,
                                      clear_model:
                                        trimmedModel.length === 0 &&
                                        Boolean(agent.model),
                                      profile:
                                        trimmedProfile.length > 0
                                          ? trimmedProfile
                                          : undefined,
                                      clear_profile:
                                        trimmedProfile.length === 0 &&
                                        Boolean(agent.profile),
                                    });
                                  }}
                                >
                                  Save Config
                                </button>
                                <button
                                  type="button"
                                  className="btn btn-sm"
                                  onClick={cancelEditing}
                                >
                                  Cancel
                                </button>
                              </div>
                            </div>
                          ) : (
                            <div className="pill-group">
                              <button
                                type="button"
                                className="btn btn-sm"
                                onClick={() => startEditing(agent)}
                              >
                                Edit Runtime Config
                              </button>
                              <button
                                type="button"
                                className="btn btn-sm btn-warning"
                                onClick={() => openRotateModal(agent)}
                              >
                                Rotate Worker Token
                              </button>
                            </div>
                          )}
                        </article>
                      );
                    })}
                  </div>
                )}
              </section>
            );
          })}
        </div>
      ) : null}

      {/* Rotate Worker Token Modal (one-time copyable secret cleared on close!) */}
      {rotateTarget ? (
        <div className="modal-backdrop" role="presentation">
          <div
            className="modal-dialog"
            role="dialog"
            aria-modal="true"
            aria-labelledby="rotate-token-title"
          >
            <div className="modal-head">
              <h2 id="rotate-token-title" className="modal-title">
                Rotate Worker Token — {rotateTarget.name}
              </h2>
              <button
                type="button"
                className="btn btn-sm btn-ghost"
                onClick={closeRotateModal}
              >
                Close
              </button>
            </div>
            {rotatedToken ? (
              <>
                <div className="modal-body">
                  <div className="offline-banner" role="alert">
                    <span>
                      <strong>Copy this token now.</strong> For security, it is
                      shown once and cleared immediately when you close this
                      dialog. ({rotatedToken.revoked_count} prior token(s)
                      revoked.)
                    </span>
                  </div>
                  <div className="form-field">
                    <label htmlFor="rotated-bearer-token">
                      One-time Worker Bearer Token
                    </label>
                    <input
                      id="rotated-bearer-token"
                      className="field-input mono-ref"
                      readOnly
                      value={rotatedToken.bearer_token}
                    />
                  </div>
                  <div className="goal-meta">
                    Token ID: {rotatedToken.token_id} · Expires:{" "}
                    {new Date(rotatedToken.expires_at).toLocaleString()}
                  </div>
                  {clipboardError ? (
                    <div className="form-error" role="alert">
                      {clipboardError}
                    </div>
                  ) : null}
                </div>
                <div className="modal-footer">
                  <button
                    type="button"
                    className="btn btn-primary"
                    onClick={() => void handleCopyToken()}
                  >
                    {copied ? "Copied!" : "Copy Token"}
                  </button>
                  <button
                    type="button"
                    className="btn"
                    onClick={closeRotateModal}
                  >
                    Done
                  </button>
                </div>
              </>
            ) : (
              <form noValidate onSubmit={handleRotateSubmit}>
                <div className="modal-body">
                  <p className="view-subtitle">
                    Rotating revokes all currently active worker tokens for{" "}
                    <strong>{rotateTarget.id}</strong> and issues a single fresh
                    short-lived bearer token.
                  </p>
                  <div className="form-field">
                    <label htmlFor="rotate-token-label">
                      Token label (optional)
                    </label>
                    <input
                      id="rotate-token-label"
                      className="field-input"
                      value={rotateLabel}
                      onChange={(e) => setRotateLabel(e.target.value)}
                      placeholder="e.g. primary-runner"
                    />
                  </div>
                  <div className="form-field">
                    <label htmlFor="rotate-token-ttl">TTL (hours)</label>
                    <input
                      id="rotate-token-ttl"
                      className="field-input"
                      type="number"
                      min={1}
                      max={720}
                      value={rotateTtlHours}
                      onChange={(e) => setRotateTtlHours(e.target.value)}
                    />
                  </div>
                  {rotateError ? (
                    <div className="form-error" role="alert">
                      {rotateError}
                    </div>
                  ) : null}
                </div>
                <div className="modal-footer">
                  <button
                    type="button"
                    className="btn"
                    onClick={closeRotateModal}
                  >
                    Cancel
                  </button>
                  <button
                    type="submit"
                    className="btn btn-warning"
                    disabled={rotateTokenMutation.isPending}
                  >
                    Confirm Rotate
                  </button>
                </div>
              </form>
            )}
          </div>
        </div>
      ) : null}

      {/* Request Roster Change Modal */}
      {rosterModalOpen ? (
        <div className="modal-backdrop" role="presentation">
          <form
            className="modal-dialog"
            role="dialog"
            aria-modal="true"
            aria-labelledby="roster-req-title"
            onSubmit={handleRosterSubmit}
          >
            <div className="modal-head">
              <h2 id="roster-req-title" className="modal-title">
                Request Roster Change
              </h2>
              <button
                type="button"
                className="btn btn-sm btn-ghost"
                onClick={closeRosterModal}
              >
                Close
              </button>
            </div>
            <div className="modal-body">
              <p className="view-subtitle">
                Roster changes are routed as a Decision Card in your Decision
                Inbox for explicit owner approval.
              </p>

              <div className="form-row-2">
                <div className="form-field">
                  <label htmlFor="roster-action">Action</label>
                  <select
                    id="roster-action"
                    className="field-select"
                    value={rosterAction}
                    onChange={(e) =>
                      setRosterAction(e.target.value as RosterChangeAction)
                    }
                  >
                    <option value="hire">Hire new agent</option>
                    <option value="promote">Promote agent</option>
                    <option value="reassign">Reassign agent</option>
                    <option value="retire">Retire agent</option>
                  </select>
                </div>

                {rosterAction !== "hire" ? (
                  <div className="form-field">
                    <label htmlFor="roster-agent">Target agent</label>
                    <select
                      id="roster-agent"
                      className="field-select"
                      value={rosterTargetAgentId}
                      onChange={(e) => setRosterTargetAgentId(e.target.value)}
                    >
                      {(data?.agents ?? []).map((a) => (
                        <option key={a.id} value={a.id}>
                          {a.name} ({a.id})
                        </option>
                      ))}
                    </select>
                  </div>
                ) : (
                  <div className="form-field">
                    <label htmlFor="roster-runtime">Runtime</label>
                    <select
                      id="roster-runtime"
                      className="field-select"
                      value={rosterRuntime}
                      onChange={(e) =>
                        setRosterRuntime(e.target.value as RuntimeKind)
                      }
                    >
                      {ALL_RUNTIMES.map((rt) => (
                        <option key={rt} value={rt}>
                          {formatRuntimeLabel(rt)}
                        </option>
                      ))}
                    </select>
                  </div>
                )}
              </div>

              {rosterAction === "hire" ? (
                <div className="form-row-2">
                  <div className="form-field">
                    <label htmlFor="roster-name">Proposed name</label>
                    <input
                      id="roster-name"
                      className="field-input"
                      value={rosterProposedName}
                      onChange={(e) => setRosterProposedName(e.target.value)}
                      placeholder="e.g. QA Automation Runner"
                    />
                  </div>
                  <div className="form-field">
                    <label htmlFor="roster-role">Proposed role</label>
                    <input
                      id="roster-role"
                      className="field-input"
                      value={rosterProposedRole}
                      onChange={(e) => setRosterProposedRole(e.target.value)}
                      placeholder="e.g. qa-engineer"
                    />
                  </div>
                </div>
              ) : rosterAction === "promote" ? (
                <div className="form-field">
                  <label htmlFor="roster-role">New role</label>
                  <input
                    id="roster-role"
                    className="field-input"
                    value={rosterProposedRole}
                    onChange={(e) => setRosterProposedRole(e.target.value)}
                    placeholder="e.g. staff-reviewer"
                  />
                </div>
              ) : null}

              {(rosterAction === "hire" || rosterAction === "reassign") &&
              (data?.teams.length ?? 0) > 0 ? (
                <div className="form-field">
                  <label htmlFor="roster-team">Target team</label>
                  <select
                    id="roster-team"
                    className="field-select"
                    value={rosterTargetTeamId}
                    onChange={(e) => setRosterTargetTeamId(e.target.value)}
                  >
                    {(data?.teams ?? []).map((t) => (
                      <option key={t.id} value={t.id}>
                        {t.name} ({t.key})
                      </option>
                    ))}
                  </select>
                </div>
              ) : null}

              <div className="form-field">
                <label htmlFor="roster-justification">Justification</label>
                <textarea
                  id="roster-justification"
                  className="field-textarea"
                  rows={3}
                  value={rosterJustification}
                  onChange={(e) => setRosterJustification(e.target.value)}
                  placeholder="Explain why this roster change is needed..."
                />
              </div>

              {rosterError ? (
                <div className="form-error" role="alert">
                  {rosterError}
                </div>
              ) : null}
            </div>
            <div className="modal-footer">
              <button
                type="button"
                className="btn"
                onClick={closeRosterModal}
              >
                Cancel
              </button>
              <button
                type="submit"
                className="btn btn-primary"
                disabled={rosterMutation.isPending}
              >
                Submit to Inbox
              </button>
            </div>
          </form>
        </div>
      ) : null}
    </>
  );
}
