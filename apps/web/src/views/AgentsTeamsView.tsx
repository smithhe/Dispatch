import { useEffect, useRef, useState, type FormEvent } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import { AgentChatPanel } from "../components/AgentChatPanel";
import { AgentHarnessAuthCard } from "../components/AgentHarnessAuthCard";
import {
  agentAuthStatusPillClass,
  formatAgentAuthStatusLabel,
} from "../lib/agentAuth";
import {
  formatAutonomyModeLabel,
  getSupportedAutonomyModes,
  supportsAutoApproveForRuntime,
} from "../lib/chatRuntime";
import {
  formatAgentInitials,
  formatOutcomeLabel,
  formatRelativeTime,
  formatRuntimeLabel,
} from "../lib/format";
import { useWorkspacePreferences } from "../lib/preferences";
import {
  ALL_RUNTIMES,
  type AgentsTeamsResponse,
  type ChatAutonomyMode,
  type HostItem,
  type OwnerAgentDetail,
  type OwnerAgentStatus,
  type RotateAgentTokenResponse,
  type RuntimeKind,
} from "../types";

const LOCAL_HOST_ID = "host_local";

function isRuntimeInstalledOnHost(
  host: HostItem | undefined,
  runtime: RuntimeKind,
): boolean {
  if (!host) return true;
  switch (runtime) {
    case "codex":
      return Boolean(host.installed_runtimes.codex);
    case "antigravity":
      return Boolean(host.installed_runtimes.antigravity);
    case "cursor_cloud":
      return Boolean(host.installed_runtimes.cursor_cloud);
  }
}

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

function formatPresenceLabel(presence: OwnerAgentDetail["presence"]): string {
  switch (presence) {
    case "busy":
      return "Busy";
    case "idle":
      return "Idle";
    case "offline":
      return "Offline";
  }
}

function formatAvailabilityLabel(status: OwnerAgentStatus): string {
  switch (status) {
    case "active":
      return "Active";
    case "paused":
      return "Paused";
    case "disabled":
      return "Disabled";
  }
}

function formatRoleLabel(role: string): string {
  const trimmed = role.trim();
  if (!trimmed) return "Agent";
  if (trimmed.toLowerCase() === "qa") return "QA";
  return trimmed
    .split(/[-_\s]+/)
    .filter(Boolean)
    .map((part) =>
      part.toLowerCase() === "qa"
        ? "QA"
        : part.charAt(0).toUpperCase() + part.slice(1),
    )
    .join(" ");
}

function formatElapsedCompact(startedAt?: string | null): string | null {
  if (!startedAt) return null;
  const ts = Date.parse(startedAt);
  if (Number.isNaN(ts)) return null;
  const mins = Math.max(0, Math.floor((Date.now() - ts) / 60_000));
  if (mins < 1) return "<1m";
  if (mins < 60) return `${mins}m`;
  const hrs = Math.floor(mins / 60);
  const remMins = mins % 60;
  return remMins > 0 ? `${hrs}h ${remMins}m` : `${hrs}h`;
}

export function AgentsTeamsView({
  initialAgentId,
}: {
  initialAgentId?: string;
} = {}) {
  const api = useWorkspaceApi();
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const [prefs] = useWorkspacePreferences();

  const agentsQuery = useQuery({
    queryKey: ["agents-teams"],
    queryFn: ({ signal }) => api.listAgentsAndTeams(undefined, signal),
    staleTime: 15_000,
    retry: false,
  });

  const hostsQuery = useQuery({
    queryKey: ["hosts"],
    queryFn: ({ signal }) => api.listHosts(undefined, signal),
    staleTime: 10_000,
    retry: false,
  });

  const hosts = hostsQuery.data?.hosts ?? [];
  const hostsById = new Map(hosts.map((h) => [h.id, h]));

  // Inline runtime config editor state
  const [editingAgentId, setEditingAgentId] = useState<string | null>(null);
  const editingAgent =
    editingAgentId && agentsQuery.data
      ? (agentsQuery.data.agents.find((a) => a.id === editingAgentId) ?? null)
      : null;

  const agentModelsQuery = useQuery({
    queryKey: [
      "agent-models",
      editingAgent?.id ?? null,
      editingAgent?.runtime ?? null,
      editingAgent?.host_id ?? LOCAL_HOST_ID,
      editingAgent?.harness_auth_status ?? null,
    ],
    queryFn: ({ signal }) =>
      api.listAgentModels(editingAgent!.id, agentsQuery.data?.org_id, signal),
    enabled: Boolean(editingAgent),
    staleTime: 30_000,
    retry: false,
  });
  const [editName, setEditName] = useState<string>("");
  const [editRole, setEditRole] = useState<string>("");
  const [editTeamId, setEditTeamId] = useState<string>("");
  const [editRuntime, setEditRuntime] = useState<RuntimeKind>("codex");
  const [editHostId, setEditHostId] = useState<string>("");
  const [editAvailability, setEditAvailability] =
    useState<OwnerAgentStatus>("active");
  const [editChatAutonomyMode, setEditChatAutonomyMode] =
    useState<ChatAutonomyMode>("approval_required");
  const [editModel, setEditModel] = useState<string>("");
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

  // Interactive agent chat drawer state (tracked by agent ID so live roster refreshes stay current)
  const [chatAgentId, setChatAgentId] = useState<string | null>(null);

  // Dedicated Hire Agent modal state
  const [hireModalOpen, setHireModalOpen] = useState(false);
  const [hireName, setHireName] = useState<string>("");
  const [hireRole, setHireRole] = useState<string>("");
  const [hireTeamId, setHireTeamId] = useState<string>("");
  const [hireHostId, setHireHostId] = useState<string>(LOCAL_HOST_ID);
  const [hireRuntime, setHireRuntime] = useState<RuntimeKind>("codex");
  const [hireChatAutonomyMode, setHireChatAutonomyMode] =
    useState<ChatAutonomyMode>("approval_required");
  const [hireError, setHireError] = useState<string | null>(null);
  const [hireBanner, setHireBanner] = useState<{
    name: string;
    hostName: string;
  } | null>(null);
  const hireSessionRef = useRef(0);
  const autoOpenedAgentRef = useRef<string | null>(null);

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

  function closeHireModal() {
    hireSessionRef.current += 1;
    setHireModalOpen(false);
    setHireError(null);
  }

  function resolveInitialRole(rawRole: string): string {
    const trimmed = rawRole.trim();
    if (trimmed) {
      return trimmed;
    }
    return prefs.agentRoles[0] ?? "Engineer";
  }

  function startEditing(agent: OwnerAgentDetail) {
    editingSessionRef.current += 1;
    editingAgentIdRef.current = agent.id;
    setEditingAgentId(agent.id);
    setEditName(agent.name);
    setEditRole(resolveInitialRole(agent.role));
    setEditTeamId(agent.team_id);
    setEditRuntime(agent.runtime);
    setEditHostId(agent.host_id ?? LOCAL_HOST_ID);
    setEditAvailability(agent.status);
    const initialAutonomy = agent.chat_autonomy_mode ?? "approval_required";
    setEditChatAutonomyMode(
      initialAutonomy === "auto_approve" &&
        !supportsAutoApproveForRuntime(agent.runtime)
        ? "approval_required"
        : initialAutonomy,
    );
    setEditModel(agent.model ?? "");
    setEditError(null);
  }

  useEffect(() => {
    if (
      editingAgent?.active_execution &&
      editChatAutonomyMode === "auto_approve" &&
      !supportsAutoApproveForRuntime(editingAgent.runtime)
    ) {
      setEditChatAutonomyMode("approval_required");
    }
  }, [
    editingAgent?.active_execution,
    editingAgent?.runtime,
    editChatAutonomyMode,
  ]);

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
      name?: string;
      role?: string;
      team_id?: string;
      runtime_kind?: RuntimeKind;
      host_id?: string;
      clear_host_id: boolean;
      availability: OwnerAgentStatus;
      chat_autonomy_mode?: ChatAutonomyMode;
      model?: string;
      clear_model?: boolean;
    }) =>
      api.updateAgentConfig(payload.agent.id, {
        name: payload.name,
        role: payload.role,
        team_id: payload.team_id,
        runtime_kind: payload.runtime_kind,
        host_id: payload.host_id,
        clear_host_id: payload.clear_host_id,
        availability: payload.availability,
        chat_autonomy_mode: payload.chat_autonomy_mode,
        model: payload.model,
        clear_model: payload.clear_model,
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
      void queryClient.invalidateQueries({ queryKey: ["hosts"] });
      void queryClient.invalidateQueries({ queryKey: ["agent-auth"] });
      void queryClient.invalidateQueries({ queryKey: ["agent-models"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
      void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
      void queryClient.invalidateQueries({ queryKey: ["chat-session-detail"] });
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
      hireSessionRef.current += 1;
      rotateResetRef.current();
    };
  }, []);

  // Allow Escape key to dismiss active modals cleanly (clearing one-time token secrets).
  useEffect(() => {
    if (!rotateTarget && !hireModalOpen) return;
    function onKeyDown(event: KeyboardEvent) {
      if (event.key !== "Escape" || event.defaultPrevented) {
        return;
      }
      event.preventDefault();
      if (rotateTarget) {
        closeRotateModal();
      } else if (hireModalOpen) {
        closeHireModal();
      }
    }
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [rotateTarget, hireModalOpen]);

  const hireMutation = useMutation({
    mutationFn: (payload: {
      sessionId: number;
      body: Parameters<typeof api.createAgent>[0];
    }) => api.createAgent(payload.body),
    onSuccess: (res, variables) => {
      queryClient.setQueryData<AgentsTeamsResponse>(
        ["agents-teams"],
        (prev) => {
          if (!prev) return prev;
          if (prev.agents.some((a) => a.id === res.id)) return prev;
          return {
            ...prev,
            agents: [...prev.agents, res],
          };
        },
      );
      if (hireSessionRef.current === variables.sessionId) {
        setHireModalOpen(false);
        setHireError(null);
        setHireName("");
        setHireBanner({
          name: res.name,
          hostName:
            res.host_name ??
            (res.host_id === LOCAL_HOST_ID
              ? "Local Host"
              : (res.host_id ?? "Local Host")),
        });
        // Immediately open Agent Settings for the newly hired agent so the operator can
        // authenticate its single harness on its assigned host right away.
        startEditing(res);
      }
      void queryClient.invalidateQueries({ queryKey: ["agents-teams"] });
      void queryClient.invalidateQueries({ queryKey: ["hosts"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
    },
    onError: (err, variables) => {
      if (hireSessionRef.current !== variables.sessionId) {
        return;
      }
      setHireError(
        err instanceof ApiError ? err.message : "Failed to hire agent.",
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

  function handleHireSubmit(event: FormEvent) {
    event.preventDefault();
    if (hireMutation.isPending) return;
    setHireError(null);
    const trimmedName = hireName.trim();
    const trimmedRole = hireRole.trim();
    if (!trimmedName) {
      setHireError("Agent name is required.");
      return;
    }
    if (!trimmedRole) {
      setHireError("Agent role is required.");
      return;
    }
    const resolvedTeamId = hireTeamId || teams[0]?.id || "";
    if (!resolvedTeamId) {
      setHireError("Create a team before hiring an agent.");
      return;
    }
    hireMutation.mutate({
      sessionId: hireSessionRef.current,
      body: {
        org_id: agentsQuery.data?.org_id,
        team_id: resolvedTeamId,
        name: trimmedName,
        role: trimmedRole,
        runtime_kind: hireRuntime,
        host_id: hireHostId || LOCAL_HOST_ID,
        chat_autonomy_mode: hireChatAutonomyMode,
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
  const agents = data?.agents ?? [];
  const teams = data?.teams ?? [];
  const agentsById = new Map(agents.map((a) => [a.id, a]));

  // Auto-open Agent Settings when navigated via `/agents?agentId=<id>` (e.g. from Chat Hub).
  useEffect(() => {
    if (!initialAgentId || autoOpenedAgentRef.current === initialAgentId) {
      return;
    }
    const target = agents.find((a) => a.id === initialAgentId);
    if (target) {
      autoOpenedAgentRef.current = initialAgentId;
      startEditing(target);
    }
  }, [agents, initialAgentId]);
  const chatAgent =
    chatAgentId !== null ? (agentsById.get(chatAgentId) ?? null) : null;
  const busyCount = agents.filter((a) => a.presence === "busy").length;
  const holdCount = agents.filter(
    (a) => a.active_execution?.outcome === "unknown_hold",
  ).length;

  return (
    <div className="agents-page">
      <header className="agents-header">
        <div className="agents-header-copy">
          <span className="dash-eyebrow">Workspace</span>
          <div className="agents-title-row">
            <h1 className="dash-hero-title">Agents &amp; Teams</h1>
            {data ? (
              <span className="agents-count-meta">
                {agents.length} {agents.length === 1 ? "agent" : "agents"} ·{" "}
                {teams.length} {teams.length === 1 ? "team" : "teams"}
                {busyCount > 0 ? ` · ${busyCount} busy` : ""}
              </span>
            ) : null}
            {holdCount > 0 ? (
              <span className="inbox-hold-flag">
                {holdCount} {holdCount === 1 ? "hold" : "holds"}
              </span>
            ) : null}
          </div>
        </div>

        <div className="agents-header-actions">
          <button
            type="button"
            className="dash-action-btn dash-action-primary"
            onClick={() => {
              hireSessionRef.current += 1;
              setHireName("");
              setHireRole(prefs.agentRoles[0] ?? "Engineer");
              setHireTeamId(teams[0]?.id ?? "");
              setHireHostId(LOCAL_HOST_ID);
              setHireRuntime("codex");
              setHireChatAutonomyMode("approval_required");
              setHireError(null);
              setHireModalOpen(true);
            }}
          >
            <svg
              width="13"
              height="13"
              viewBox="0 0 16 16"
              fill="none"
              aria-hidden="true"
            >
              <path
                d="M8 3.25v9.5M3.25 8h9.5"
                stroke="currentColor"
                strokeWidth="1.5"
                strokeLinecap="round"
              />
            </svg>
            Hire Agent
          </button>
          <button
            type="button"
            className={`dash-action-icon${agentsQuery.isFetching ? " is-spinning" : ""}`}
            aria-label="Refresh"
            title="Refresh agent roster"
            onClick={() => void agentsQuery.refetch()}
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

      {hireBanner ? (
        <div className="success-banner" role="status">
          <span>
            Hired <strong>{hireBanner.name}</strong> on{" "}
            <strong>{hireBanner.hostName}</strong>. Sign in to its harness below
            to activate live turns.
          </span>
          <button
            type="button"
            className="btn btn-sm btn-ghost"
            onClick={() => setHireBanner(null)}
          >
            Dismiss
          </button>
        </div>
      ) : null}

      {agentsQuery.isLoading && !data ? (
        <section className="inbox-empty-card">
          <p className="inbox-empty-sub">
            Loading organization teams and persistent agent roster...
          </p>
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
      ) : data && teams.length === 0 && agents.length === 0 ? (
        <section className="inbox-empty-card">
          <h2 className="inbox-empty-title">No Teams or Agents Configured</h2>
          <p className="inbox-empty-sub">
            Click Hire Agent to onboard your first agent once a team is created.
          </p>
        </section>
      ) : data ? (
        <div className="agents-teams-stack">
          {teams.map((team) => {
            const teamAgents = agents.filter((a) => a.team_id === team.id);
            const teamBusy = teamAgents.filter(
              (a) => a.presence === "busy",
            ).length;
            const teamIdle = teamAgents.filter(
              (a) => a.presence === "idle",
            ).length;
            return (
              <section
                key={team.id}
                className="agents-team-section"
                aria-label={`Team ${team.name}`}
              >
                <div className="agents-team-head">
                  <div className="agents-team-title-group">
                    <h2 className="agents-team-title">{team.name}</h2>
                    <span className="agents-team-key">{team.key}</span>
                  </div>
                  <div className="agents-team-stats">
                    {teamBusy > 0 ? (
                      <span className="agents-team-stat is-busy">
                        {teamBusy} busy
                      </span>
                    ) : null}
                    {teamIdle > 0 ? (
                      <span className="agents-team-stat is-idle">
                        {teamIdle} idle
                      </span>
                    ) : null}
                    <span className="agents-team-total">
                      {teamAgents.length}{" "}
                      {teamAgents.length === 1 ? "agent" : "agents"}
                    </span>
                  </div>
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
                      const isHold =
                        agent.active_execution?.outcome === "unknown_hold";
                      const elapsed = formatElapsedCompact(
                        agent.active_execution?.started_at,
                      );

                      return (
                        <article
                          key={agent.id}
                          className={`roster-card${
                            isHold
                              ? " roster-card-hold"
                              : agent.presence === "busy"
                                ? " roster-card-busy"
                                : ""
                          }`}
                          aria-label={`Agent ${agent.name}`}
                        >
                          <div className="roster-card-head">
                            <div className="roster-identity">
                              <span
                                className="roster-avatar"
                                aria-hidden="true"
                              >
                                {formatAgentInitials(agent.name)}
                                <span
                                  className={`roster-presence-dot is-${
                                    isHold ? "hold" : agent.presence
                                  }`}
                                />
                              </span>
                              <div className="roster-identity-copy">
                                <div
                                  className="roster-name"
                                  title={`Agent ID: ${agent.id}`}
                                >
                                  {agent.name}
                                </div>
                                <div className="roster-role">
                                  {formatRoleLabel(agent.role)}
                                </div>
                              </div>
                            </div>
                            <div className="roster-badges">
                              <span className="roster-runtime-tag">
                                {formatRuntimeLabel(agent.runtime)}
                              </span>
                              {agent.harness_auth_status ? (
                                <button
                                  type="button"
                                  className={`${agentAuthStatusPillClass(agent.harness_auth_status)} roster-provider-pill-btn`}
                                  title={
                                    agent.harness_auth_status === "host_offline"
                                      ? `${agent.host_name ?? "Assigned host"} is offline — open Settings → Hosts`
                                      : `${formatRuntimeLabel(agent.runtime)} on ${agent.host_name ?? "Local Host"}: ${formatAgentAuthStatusLabel(agent.harness_auth_status)}`
                                  }
                                  onClick={() => {
                                    if (
                                      agent.harness_auth_status ===
                                      "host_offline"
                                    ) {
                                      void navigate({
                                        to: "/settings",
                                        search: { tab: "hosts" },
                                      });
                                    } else {
                                      startEditing(agent);
                                    }
                                  }}
                                >
                                  {formatAgentAuthStatusLabel(
                                    agent.harness_auth_status,
                                  )}
                                </button>
                              ) : null}
                              <span
                                className={
                                  isHold
                                    ? "pill pill-stopped"
                                    : presenceBadgeClass(agent.presence)
                                }
                              >
                                {isHold
                                  ? "Hold"
                                  : formatPresenceLabel(agent.presence)}
                              </span>
                            </div>
                          </div>

                          {agent.active_execution ? (
                            <button
                              type="button"
                              className={`roster-exec-card${isHold ? " is-hold" : ""}`}
                              onClick={() =>
                                void navigate({
                                  to: "/board",
                                  search: {
                                    ticket: agent.active_execution!.ticket_id,
                                  },
                                })
                              }
                            >
                              <div className="roster-exec-top">
                                <span
                                  className={`roster-exec-status${isHold ? " is-hold" : ""}`}
                                >
                                  <span
                                    className="roster-exec-dot"
                                    aria-hidden="true"
                                  />
                                  {formatOutcomeLabel(
                                    agent.active_execution.outcome,
                                  )}
                                </span>
                                <span className="roster-exec-right">
                                  {elapsed ? (
                                    <span className="roster-exec-elapsed">
                                      {elapsed}
                                    </span>
                                  ) : null}
                                  <span
                                    className="roster-exec-arrow"
                                    aria-hidden="true"
                                  >
                                    ↗
                                  </span>
                                </span>
                              </div>
                              <div className="roster-exec-title">
                                {agent.active_execution.ticket_title}
                              </div>
                              {agent.active_execution.hold_reason ? (
                                <div className="roster-exec-hold-reason">
                                  {agent.active_execution.hold_reason}
                                </div>
                              ) : null}
                            </button>
                          ) : null}

                          <dl className="roster-props">
                            <div className="roster-prop-row">
                              <dt>Availability</dt>
                              <dd
                                className={`roster-prop-status is-${agent.status}`}
                              >
                                <span
                                  className="roster-prop-dot"
                                  aria-hidden="true"
                                />
                                {formatAvailabilityLabel(agent.status)}
                              </dd>
                            </div>
                            <div className="roster-prop-row">
                              <dt>Chat autonomy</dt>
                              <dd>
                                {formatAutonomyModeLabel(
                                  agent.chat_autonomy_mode,
                                )}
                              </dd>
                            </div>
                            <div className="roster-prop-row">
                              <dt>Model</dt>
                              <dd className={!agent.model ? "is-muted" : ""}>
                                {agent.model ?? "Default"}
                                {agent.profile ? ` · ${agent.profile}` : ""}
                              </dd>
                            </div>
                            <div className="roster-prop-row">
                              <dt>Host</dt>
                              <dd className="roster-host-inline">
                                <span
                                  className={`roster-host-dot is-${agent.host_status ?? "online"}`}
                                  aria-hidden="true"
                                />
                                <span>
                                  {agent.host_name ??
                                    (agent.host_id === LOCAL_HOST_ID ||
                                    !agent.host_id
                                      ? "Local Host"
                                      : agent.host_id)}
                                </span>
                              </dd>
                            </div>
                            {agent.harness_account_hint ? (
                              <div className="roster-prop-row">
                                <dt>Account</dt>
                                <dd title={agent.harness_account_hint}>
                                  {agent.harness_account_hint}
                                </dd>
                              </div>
                            ) : null}
                            <div className="roster-prop-row">
                              <dt>Worker tokens</dt>
                              <dd
                                className={
                                  activeTokens.length === 0 ? "is-muted" : ""
                                }
                              >
                                {activeTokens.length} active
                                {agent.tokens.length > activeTokens.length
                                  ? ` · ${agent.tokens.length} total`
                                  : ""}
                              </dd>
                            </div>
                            {agent.last_heartbeat_at ? (
                              <div className="roster-prop-row">
                                <dt>Heartbeat</dt>
                                <dd className="roster-prop-time">
                                  {formatRelativeTime(agent.last_heartbeat_at)}
                                </dd>
                              </div>
                            ) : null}
                            {manager ? (
                              <div className="roster-prop-row">
                                <dt>Reports to</dt>
                                <dd>{manager.name}</dd>
                              </div>
                            ) : null}
                            {agent.direct_report_ids.length > 0 ? (
                              <div className="roster-prop-row">
                                <dt>Direct reports</dt>
                                <dd>
                                  {agent.direct_report_ids
                                    .map(
                                      (id) => agentsById.get(id)?.name ?? id,
                                    )
                                    .join(", ")}
                                </dd>
                              </div>
                            ) : null}
                          </dl>

                          {isEditing ? (
                            <div className="inline-editor">
                              <div className="form-row-2">
                                <div className="form-field">
                                  <label htmlFor={`name-${agent.id}`}>
                                    Name
                                  </label>
                                  <input
                                    id={`name-${agent.id}`}
                                    className="field-input inbox-field-control"
                                    value={editName}
                                    onChange={(e) =>
                                      setEditName(e.target.value)
                                    }
                                    placeholder="Agent display name"
                                  />
                                </div>
                                <div className="form-field">
                                  <div className="roster-label-row">
                                    <label htmlFor={`role-${agent.id}`}>
                                      Role
                                    </label>
                                    <button
                                      type="button"
                                      className="roster-inline-link"
                                      onClick={() =>
                                        void navigate({ to: "/settings" })
                                      }
                                    >
                                      Edit list
                                    </button>
                                  </div>
                                  <select
                                    id={`role-${agent.id}`}
                                    className="field-select inbox-field-control"
                                    value={editRole}
                                    onChange={(e) =>
                                      setEditRole(e.target.value)
                                    }
                                  >
                                    {(prefs.agentRoles.includes(editRole)
                                      ? prefs.agentRoles
                                      : [editRole, ...prefs.agentRoles]
                                    ).map((roleOption) => (
                                      <option
                                        key={roleOption}
                                        value={roleOption}
                                      >
                                        {roleOption}
                                      </option>
                                    ))}
                                  </select>
                                </div>
                              </div>

                              <div className="form-row-2">
                                <div className="form-field">
                                  <label htmlFor={`rt-${agent.id}`}>
                                    Harness
                                  </label>
                                  <select
                                    id={`rt-${agent.id}`}
                                    className="field-select inbox-field-control"
                                    value={
                                      agent.active_execution
                                        ? agent.runtime
                                        : editRuntime
                                    }
                                    disabled={Boolean(agent.active_execution)}
                                    onChange={(e) => {
                                      const nextRuntime = e.target
                                        .value as RuntimeKind;
                                      setEditRuntime(nextRuntime);
                                      if (
                                        editChatAutonomyMode ===
                                          "auto_approve" &&
                                        !supportsAutoApproveForRuntime(
                                          nextRuntime,
                                        )
                                      ) {
                                        setEditChatAutonomyMode(
                                          "approval_required",
                                        );
                                      }
                                    }}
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
                                    className="field-select inbox-field-control"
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

                              <div className="form-row-2">
                                {teams.length > 0 ? (
                                  <div className="form-field">
                                    <label htmlFor={`team-${agent.id}`}>
                                      Team
                                    </label>
                                    <select
                                      id={`team-${agent.id}`}
                                      className="field-select inbox-field-control"
                                      value={editTeamId}
                                      disabled={Boolean(agent.active_execution)}
                                      onChange={(e) =>
                                        setEditTeamId(e.target.value)
                                      }
                                    >
                                      {teams.map((t) => (
                                        <option key={t.id} value={t.id}>
                                          {t.name} ({t.key})
                                        </option>
                                      ))}
                                    </select>
                                  </div>
                                ) : null}
                                <div className="form-field">
                                  <div className="roster-label-row">
                                    <label htmlFor={`host-${agent.id}`}>
                                      Assigned Host
                                    </label>
                                    <button
                                      type="button"
                                      className="roster-inline-link"
                                      onClick={() =>
                                        void navigate({
                                          to: "/settings",
                                          search: { tab: "hosts" },
                                        })
                                      }
                                    >
                                      Manage hosts
                                    </button>
                                  </div>
                                  <select
                                    id={`host-${agent.id}`}
                                    className="field-select inbox-field-control"
                                    value={
                                      agent.active_execution
                                        ? (agent.host_id ?? LOCAL_HOST_ID)
                                        : editHostId || LOCAL_HOST_ID
                                    }
                                    disabled={Boolean(agent.active_execution)}
                                    onChange={(e) =>
                                      setEditHostId(e.target.value)
                                    }
                                  >
                                    {(() => {
                                      const effectiveHostId =
                                        agent.active_execution
                                          ? (agent.host_id ?? LOCAL_HOST_ID)
                                          : editHostId || LOCAL_HOST_ID;
                                      return effectiveHostId &&
                                        effectiveHostId !== LOCAL_HOST_ID &&
                                        !hostsById.has(effectiveHostId) ? (
                                        <option value={effectiveHostId}>
                                          {agent.host_name ?? effectiveHostId}{" "}
                                          (Offline / Revoked)
                                        </option>
                                      ) : null;
                                    })()}
                                    {hosts.length > 0 ? (
                                      hosts.map((h) => (
                                        <option key={h.id} value={h.id}>
                                          {h.name} (
                                          {h.connection_status === "online"
                                            ? "Online"
                                            : "Offline"}
                                          )
                                        </option>
                                      ))
                                    ) : (
                                      <option value={LOCAL_HOST_ID}>
                                        Local Host (Online)
                                      </option>
                                    )}
                                  </select>
                                </div>
                              </div>

                              {agent.active_execution ? (
                                <p className="roster-lock-hint">
                                  Team, Harness, and Assigned Host are locked
                                  while an execution is active or on hold. Name,
                                  availability, and model can still be updated.
                                </p>
                              ) : null}

                              <AgentHarnessAuthCard
                                agent={agent}
                                onNavigateHosts={() =>
                                  void navigate({
                                    to: "/settings",
                                    search: { tab: "hosts" },
                                  })
                                }
                              />

                              <div className="form-field">
                                {(() => {
                                  const liveModels =
                                    agentModelsQuery.data?.models ?? [];
                                  const persistedModel = (
                                    agent.model ?? ""
                                  ).trim();
                                  const trimmedCurrent = editModel.trim();
                                  const hasPersistedSynthetic =
                                    persistedModel.length > 0 &&
                                    !liveModels.some(
                                      (m) => m.id === persistedModel,
                                    );
                                  const hasDraftSynthetic =
                                    trimmedCurrent.length > 0 &&
                                    trimmedCurrent !== persistedModel &&
                                    !liveModels.some(
                                      (m) => m.id === trimmedCurrent,
                                    );
                                  const hasSyntheticCurrent =
                                    hasPersistedSynthetic || hasDraftSynthetic;
                                  const pendingRuntimeChange =
                                    !agent.active_execution &&
                                    editRuntime !== agent.runtime;
                                  const pendingTargetChange =
                                    pendingRuntimeChange ||
                                    (!agent.active_execution &&
                                      (editHostId.trim() || LOCAL_HOST_ID) !==
                                        (agent.host_id ?? LOCAL_HOST_ID));
                                  const allowlistActive = Boolean(
                                    agentModelsQuery.data?.allowlist_active,
                                  );
                                  const modelStatus =
                                    agentModelsQuery.data?.status;
                                  const blockedStatus =
                                    persistedModel.length === 0 &&
                                    liveModels.length === 0 &&
                                    !hasSyntheticCurrent &&
                                    (modelStatus === "auth_required" ||
                                      modelStatus === "host_offline" ||
                                      modelStatus === "binary_missing" ||
                                      modelStatus === "error")
                                      ? modelStatus
                                      : null;
                                  const blockedPlaceholder =
                                    blockedStatus === "auth_required"
                                      ? "Sign in to load available models…"
                                      : blockedStatus === "host_offline"
                                        ? "Host offline — reconnect to load models…"
                                        : blockedStatus === "binary_missing"
                                          ? "Harness CLI not found on host…"
                                          : blockedStatus === "error"
                                            ? "Unable to load models — click Refresh…"
                                            : null;
                                  const targetHostLabel =
                                    agentModelsQuery.data?.host_name ??
                                    agent.host_name ??
                                    "Local Host";
                                  return (
                                    <>
                                      <div
                                        style={{
                                          display: "flex",
                                          alignItems: "center",
                                          justifyContent: "space-between",
                                          gap: "8px",
                                        }}
                                      >
                                        <label htmlFor={`model-${agent.id}`}>
                                          Model
                                        </label>
                                        <button
                                          type="button"
                                          className="inbox-btn roster-btn-sm"
                                          disabled={
                                            agentModelsQuery.isFetching ||
                                            pendingRuntimeChange
                                          }
                                          onClick={() =>
                                            void agentModelsQuery.refetch()
                                          }
                                        >
                                          {agentModelsQuery.isFetching
                                            ? "Refreshing…"
                                            : "Refresh"}
                                        </button>
                                      </div>
                                      <select
                                        id={`model-${agent.id}`}
                                        className="field-select inbox-field-control"
                                        value={editModel}
                                        onChange={(e) =>
                                          setEditModel(e.target.value)
                                        }
                                        disabled={
                                          pendingRuntimeChange ||
                                          Boolean(blockedStatus) ||
                                          (agentModelsQuery.isLoading &&
                                            !agentModelsQuery.data &&
                                            !trimmedCurrent &&
                                            persistedModel.length === 0)
                                        }
                                      >
                                        {blockedPlaceholder ? (
                                          <option value="">
                                            {blockedPlaceholder}
                                          </option>
                                        ) : allowlistActive ? (
                                          !trimmedCurrent ? (
                                            <option value="" disabled>
                                              Select an allowed model…
                                            </option>
                                          ) : null
                                        ) : (
                                          <option value="">
                                            Default (harness default)
                                          </option>
                                        )}
                                        {hasPersistedSynthetic ? (
                                          <option value={persistedModel}>
                                            {persistedModel} (Current)
                                          </option>
                                        ) : null}
                                        {hasDraftSynthetic ? (
                                          <option value={editModel}>
                                            {editModel} (Current)
                                          </option>
                                        ) : null}
                                        {liveModels.map((model) => (
                                          <option
                                            key={model.id}
                                            value={model.id}
                                          >
                                            {model.display_name}
                                            {model.is_default
                                              ? " (default)"
                                              : ""}
                                          </option>
                                        ))}
                                      </select>
                                      {pendingTargetChange ? (
                                        <span className="chat-hub-field-hint">
                                          Save Harness or Assigned Host changes
                                          first to discover models for the new
                                          target.
                                        </span>
                                      ) : agentModelsQuery.isLoading ? (
                                        <span className="chat-hub-field-hint">
                                          Loading models from {targetHostLabel}…
                                        </span>
                                      ) : agentModelsQuery.isError ? (
                                        <span className="chat-hub-field-hint">
                                          Unable to load live models from{" "}
                                          {targetHostLabel}. Click Refresh to
                                          retry.
                                        </span>
                                      ) : agentModelsQuery.data?.status ===
                                        "auth_required" ? (
                                        <span className="chat-hub-field-hint">
                                          Sign in to this agent&apos;s harness
                                          above to load available models.
                                        </span>
                                      ) : agentModelsQuery.data?.status ===
                                        "host_offline" ? (
                                        <span className="chat-hub-field-hint">
                                          Host {targetHostLabel} is offline.
                                          Reconnect dispatch-host to load live
                                          models.
                                        </span>
                                      ) : agentModelsQuery.data?.status ===
                                        "binary_missing" ? (
                                        <span className="chat-hub-field-hint">
                                          Install the harness CLI on{" "}
                                          {targetHostLabel} to discover
                                          available models.
                                        </span>
                                      ) : agentModelsQuery.data?.status ===
                                        "error" ? (
                                        <span className="chat-hub-field-hint">
                                          {agentModelsQuery.data.error ??
                                            `Unable to discover models on ${targetHostLabel}.`}
                                        </span>
                                      ) : agentModelsQuery.data
                                          ?.allowlist_active ? (
                                        <span className="chat-hub-field-hint">
                                          Filtered by organization model policy
                                          ({liveModels.length} allowed).
                                        </span>
                                      ) : null}
                                    </>
                                  );
                                })()}
                              </div>

                              {(() => {
                                const effectiveRuntime: RuntimeKind =
                                  agent.active_execution
                                    ? agent.runtime
                                    : editRuntime;
                                const effectiveAutonomyMode: ChatAutonomyMode =
                                  editChatAutonomyMode === "auto_approve" &&
                                  !supportsAutoApproveForRuntime(
                                    effectiveRuntime,
                                  )
                                    ? "approval_required"
                                    : editChatAutonomyMode;
                                return (
                                  <div className="form-field">
                                    <label htmlFor={`autonomy-${agent.id}`}>
                                      Chat Autonomy Mode
                                    </label>
                                    <select
                                      id={`autonomy-${agent.id}`}
                                      className="field-select inbox-field-control"
                                      value={effectiveAutonomyMode}
                                      onChange={(e) =>
                                        setEditChatAutonomyMode(
                                          e.target.value as ChatAutonomyMode,
                                        )
                                      }
                                    >
                                      {getSupportedAutonomyModes(
                                        effectiveRuntime,
                                      ).map((opt) => (
                                        <option
                                          key={opt.value}
                                          value={opt.value}
                                        >
                                          {opt.label}
                                        </option>
                                      ))}
                                    </select>
                                    <span className="chat-hub-field-hint">
                                      Product safety policies and
                                      Review-vs-Trust settings always cap an
                                      agent&apos;s effective authority.
                                    </span>
                                  </div>
                                );
                              })()}

                              {editError ? (
                                <div className="form-error" role="alert">
                                  {editError}
                                </div>
                              ) : null}

                              <div className="roster-editor-actions">
                                <button
                                  type="button"
                                  className="inbox-btn inbox-btn-primary roster-btn-sm"
                                  disabled={updateAgentMutation.isPending}
                                  onClick={() => {
                                    const trimmedName = editName.trim();
                                    if (!trimmedName) {
                                      setEditError("Agent name cannot be empty.");
                                      return;
                                    }
                                    const trimmedRole = editRole.trim();
                                    setEditError(null);
                                    const hasActiveExec = Boolean(
                                      agent.active_execution,
                                    );
                                    const trimmedHost = editHostId.trim();
                                    const prevEffectiveHost =
                                      agent.host_id ?? LOCAL_HOST_ID;
                                    const nextEffectiveHost =
                                      trimmedHost || LOCAL_HOST_ID;
                                    const hostChanged =
                                      nextEffectiveHost !== prevEffectiveHost;
                                    const runtimeChanged =
                                      editRuntime !== agent.runtime;
                                    const willSwitchRuntime =
                                      !hasActiveExec && runtimeChanged;
                                    const effectiveRuntime: RuntimeKind =
                                      hasActiveExec
                                        ? agent.runtime
                                        : editRuntime;
                                    const effectiveAutonomyMode: ChatAutonomyMode =
                                      editChatAutonomyMode === "auto_approve" &&
                                      !supportsAutoApproveForRuntime(
                                        effectiveRuntime,
                                      )
                                        ? "approval_required"
                                        : editChatAutonomyMode;
                                    const prevModel = (
                                      agent.model ?? ""
                                    ).trim();
                                    const trimmedModel = editModel.trim();
                                    const modelChanged =
                                      trimmedModel !== prevModel;
                                    updateAgentMutation.mutate({
                                      agent,
                                      sessionId: editingSessionRef.current,
                                      name:
                                        trimmedName !== agent.name
                                          ? trimmedName
                                          : undefined,
                                      role:
                                        trimmedRole &&
                                        trimmedRole !== agent.role.trim()
                                          ? trimmedRole
                                          : undefined,
                                      team_id:
                                        !hasActiveExec &&
                                        editTeamId &&
                                        editTeamId !== agent.team_id
                                          ? editTeamId
                                          : undefined,
                                      runtime_kind: willSwitchRuntime
                                        ? editRuntime
                                        : undefined,
                                      host_id:
                                        !hasActiveExec &&
                                        hostChanged &&
                                        trimmedHost.length > 0
                                          ? trimmedHost
                                          : undefined,
                                      clear_host_id:
                                        !hasActiveExec &&
                                        hostChanged &&
                                        trimmedHost.length === 0 &&
                                        Boolean(agent.host_id),
                                      availability: editAvailability,
                                      chat_autonomy_mode: effectiveAutonomyMode,
                                      model:
                                        !willSwitchRuntime &&
                                        modelChanged &&
                                        trimmedModel.length > 0
                                          ? trimmedModel
                                          : undefined,
                                      clear_model: willSwitchRuntime
                                        ? prevModel.length > 0
                                          ? true
                                          : undefined
                                        : modelChanged &&
                                            trimmedModel.length === 0 &&
                                            prevModel.length > 0
                                          ? true
                                          : undefined,
                                    });
                                  }}
                                >
                                  Save Config
                                </button>
                                <button
                                  type="button"
                                  className="inbox-btn roster-btn-sm"
                                  onClick={cancelEditing}
                                >
                                  Close Settings
                                </button>
                              </div>
                            </div>
                          ) : (
                            <div className="roster-card-footer">
                              <button
                                type="button"
                                className="roster-action-btn roster-action-chat"
                                onClick={() => setChatAgentId(agent.id)}
                              >
                                Chat
                              </button>
                              <button
                                type="button"
                                className="roster-action-btn"
                                onClick={() => startEditing(agent)}
                              >
                                Agent Settings
                              </button>
                              <button
                                type="button"
                                className="roster-action-btn roster-action-token"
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
                    className="inbox-btn inbox-btn-primary"
                    onClick={() => void handleCopyToken()}
                  >
                    {copied ? "Copied!" : "Copy Token"}
                  </button>
                  <button
                    type="button"
                    className="inbox-btn"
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
                    <strong>{rotateTarget.name}</strong> and issues a single
                    fresh short-lived bearer token.
                  </p>
                  <div className="form-field">
                    <label htmlFor="rotate-token-label">
                      Token label (optional)
                    </label>
                    <input
                      id="rotate-token-label"
                      className="field-input inbox-field-control"
                      value={rotateLabel}
                      onChange={(e) => setRotateLabel(e.target.value)}
                      placeholder="e.g. primary-runner"
                    />
                  </div>
                  <div className="form-field">
                    <label htmlFor="rotate-token-ttl">TTL (hours)</label>
                    <input
                      id="rotate-token-ttl"
                      className="field-input inbox-field-control"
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
                    className="inbox-btn"
                    onClick={closeRotateModal}
                  >
                    Cancel
                  </button>
                  <button
                    type="submit"
                    className="inbox-btn inbox-btn-warning"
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

      {/* Dedicated Hire Agent Modal */}
      {hireModalOpen ? (
        <div className="modal-backdrop" role="presentation">
          <form
            className="modal-dialog"
            role="dialog"
            aria-modal="true"
            aria-labelledby="hire-agent-title"
            onSubmit={handleHireSubmit}
          >
            <div className="modal-head">
              <h2 id="hire-agent-title" className="modal-title">
                Hire Agent
              </h2>
              <button
                type="button"
                className="btn btn-sm btn-ghost"
                onClick={closeHireModal}
              >
                Close
              </button>
            </div>
            <div className="modal-body">
              <p className="view-subtitle">
                Create a new persistent agent on your workspace roster.
              </p>

              <div className="form-row-2">
                <div className="form-field">
                  <label htmlFor="hire-name">Name</label>
                  <input
                    id="hire-name"
                    className="field-input inbox-field-control"
                    value={hireName}
                    onChange={(e) => setHireName(e.target.value)}
                    placeholder="e.g. QA Automation Runner"
                    required
                  />
                </div>
                <div className="form-field">
                  <label htmlFor="hire-role">Role</label>
                  <select
                    id="hire-role"
                    className="field-select inbox-field-control"
                    value={hireRole}
                    onChange={(e) => setHireRole(e.target.value)}
                  >
                    {(prefs.agentRoles.length > 0
                      ? prefs.agentRoles
                      : ["Engineer"]
                    ).map((roleOption) => (
                      <option key={roleOption} value={roleOption}>
                        {roleOption}
                      </option>
                    ))}
                  </select>
                </div>
              </div>

              <div className="form-row-2">
                {teams.length > 0 ? (
                  <div className="form-field">
                    <label htmlFor="hire-team">Team</label>
                    <select
                      id="hire-team"
                      className="field-select inbox-field-control"
                      value={hireTeamId || teams[0]?.id || ""}
                      onChange={(e) => setHireTeamId(e.target.value)}
                    >
                      {teams.map((t) => (
                        <option key={t.id} value={t.id}>
                          {t.name} ({t.key})
                        </option>
                      ))}
                    </select>
                  </div>
                ) : null}

                <div className="form-field">
                  <div className="roster-label-row">
                    <label htmlFor="hire-host">Host</label>
                    <button
                      type="button"
                      className="roster-inline-link"
                      onClick={() => {
                        closeHireModal();
                        void navigate({
                          to: "/settings",
                          search: { tab: "hosts" },
                        });
                      }}
                    >
                      Link remote host
                    </button>
                  </div>
                  <select
                    id="hire-host"
                    className="field-select inbox-field-control"
                    value={hireHostId}
                    onChange={(e) => setHireHostId(e.target.value)}
                  >
                    {hosts.length > 0 ? (
                      hosts.map((h) => (
                        <option key={h.id} value={h.id}>
                          {h.name} (
                          {h.connection_status === "online"
                            ? "Online"
                            : "Offline"}
                          )
                        </option>
                      ))
                    ) : (
                      <option value={LOCAL_HOST_ID}>Local Host (Online)</option>
                    )}
                  </select>
                </div>
              </div>

              <div className="form-field">
                <label htmlFor="hire-runtime">Harness (1 per agent)</label>
                <select
                  id="hire-runtime"
                  className="field-select inbox-field-control"
                  value={hireRuntime}
                  onChange={(e) => {
                    const nextRuntime = e.target.value as RuntimeKind;
                    setHireRuntime(nextRuntime);
                    if (
                      hireChatAutonomyMode === "auto_approve" &&
                      !supportsAutoApproveForRuntime(nextRuntime)
                    ) {
                      setHireChatAutonomyMode("approval_required");
                    }
                  }}
                >
                  {ALL_RUNTIMES.map((rt) => {
                    const selectedHost = hostsById.get(hireHostId);
                    const installed = isRuntimeInstalledOnHost(
                      selectedHost,
                      rt,
                    );
                    return (
                      <option key={rt} value={rt}>
                        {formatRuntimeLabel(rt)}
                        {selectedHost && !installed
                          ? " — CLI not detected on host"
                          : ""}
                      </option>
                    );
                  })}
                </select>
              </div>

              {(() => {
                const selectedHost = hostsById.get(hireHostId);
                if (!selectedHost) return null;
                const selectedInstalled = isRuntimeInstalledOnHost(
                  selectedHost,
                  hireRuntime,
                );
                const hostOffline =
                  selectedHost.connection_status === "offline";
                return (
                  <div className="provider-readiness-box">
                    {hostOffline ? (
                      <div className="provider-readiness-callout" role="status">
                        <span>
                          <strong>{selectedHost.name}</strong> is currently
                          offline. Reconnect it in Settings → Hosts before
                          signing in this agent.
                        </span>
                        <button
                          type="button"
                          className="roster-inline-link"
                          onClick={() => {
                            closeHireModal();
                            void navigate({
                              to: "/settings",
                              search: { tab: "hosts" },
                            });
                          }}
                        >
                          Settings → Hosts
                        </button>
                      </div>
                    ) : !selectedInstalled ? (
                      <div className="provider-readiness-callout" role="status">
                        <span>
                          <strong>{formatRuntimeLabel(hireRuntime)}</strong> CLI
                          was not detected on{" "}
                          <strong>{selectedHost.name}</strong>. Install the CLI
                          on that host (or configure an API key in Agent
                          Settings).
                        </span>
                      </div>
                    ) : (
                      <span className="chat-hub-field-hint">
                        After hiring, Agent Settings will open immediately so
                        you can sign in to {formatRuntimeLabel(hireRuntime)} on{" "}
                        {selectedHost.name}.
                      </span>
                    )}
                  </div>
                );
              })()}

              <div className="form-field">
                <label htmlFor="hire-autonomy">Chat Autonomy Mode</label>
                <select
                  id="hire-autonomy"
                  className="field-select inbox-field-control"
                  value={hireChatAutonomyMode}
                  onChange={(e) =>
                    setHireChatAutonomyMode(e.target.value as ChatAutonomyMode)
                  }
                >
                  {getSupportedAutonomyModes(hireRuntime).map((opt) => (
                    <option key={opt.value} value={opt.value}>
                      {opt.label}
                    </option>
                  ))}
                </select>
                <span className="chat-hub-field-hint">
                  Product safety policies and Review-vs-Trust settings always
                  cap an agent&apos;s effective authority.
                </span>
              </div>

              {!data ? (
                <div className="form-error" role="status">
                  {agentsQuery.isFetching
                    ? "Loading workspace teams..."
                    : "Unable to load workspace teams. Close and refresh to try again."}
                </div>
              ) : teams.length === 0 ? (
                <div className="form-error" role="status">
                  Create a team before hiring an agent.
                </div>
              ) : null}

              {hireError ? (
                <div className="form-error" role="alert">
                  {hireError}
                </div>
              ) : null}
            </div>
            <div className="modal-footer">
              <button
                type="button"
                className="inbox-btn"
                onClick={closeHireModal}
              >
                Cancel
              </button>
              <button
                type="submit"
                className="inbox-btn inbox-btn-primary"
                disabled={hireMutation.isPending || !data || teams.length === 0}
              >
                {hireMutation.isPending ? "Hiring..." : "Hire Agent"}
              </button>
            </div>
          </form>
        </div>
      ) : null}

      {/* Interactive Agent Chat Drawer */}
      {chatAgent ? (
        <AgentChatPanel
          key={chatAgent.id}
          variant="drawer"
          orgId={data?.org_id}
          defaultAgentId={chatAgent.id}
          filterByDefaultAgent
          heading={`Chat with ${chatAgent.name}`}
          subheading={`${formatRoleLabel(chatAgent.role)} · ${formatRuntimeLabel(chatAgent.runtime)}${chatAgent.model ? ` · ${chatAgent.model}` : ""}`}
          onNavigateAgentSettings={(agentId) => {
            setChatAgentId(null);
            const target = agentsById.get(agentId);
            if (target) {
              startEditing(target);
            }
          }}
          onNavigateHosts={() => {
            setChatAgentId(null);
            void navigate({ to: "/settings", search: { tab: "hosts" } });
          }}
          onClose={() => setChatAgentId(null)}
        />
      ) : null}
    </div>
  );
}
