import { useEffect, useRef, useState, type FormEvent } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import { ModalLayer } from "../components/ModalLayer";
import { SensitiveText } from "../components/SensitiveText";
import { ActivityKindIcon } from "../components/ActivityKindIcon";
import { AgentChatPanel } from "../components/AgentChatPanel";
import { AgentHarnessAuthCard } from "../components/AgentHarnessAuthCard";
import {
  agentAuthStatusPillClass,
  formatAgentAuthStatusLabel,
} from "../lib/agentAuth";
import {
  agentModelsPrefixKey,
  agentModelsQueryKey,
  LOCAL_HOST_ID,
} from "../lib/agentModelsQuery";
import {
  formatAutonomyModeLabel,
  getSupportedAutonomyModes,
  supportsAutoApproveForRuntime,
} from "../lib/chatRuntime";
import {
  formatAgentInitials,
  formatRelativeTime,
  formatRuntimeLabel,
} from "../lib/format";
import { formatAgentRoleLabel } from "../lib/formatRole";
import {
  agentActivity,
  describeLiveActivityStatus,
  LIVE_ACTIVITY_KIND_LABELS,
  liveActivityTarget,
} from "../lib/liveActivity";
import {
  formatModelDisplayLabel,
  parseModelCatalog,
  pickDefaultVariantForBase,
  resolveSelectedModel,
  resolveVariantForCapabilityChange,
} from "../lib/modelOptions";
import { useWorkspacePreferences } from "../lib/preferences";
import {
  ALL_RUNTIMES,
  type AgentsTeamsResponse,
  type ChatAutonomyMode,
  type HostItem,
  type OwnerAgentDetail,
  type OwnerAgentStatus,
  type RuntimeKind,
} from "../types";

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

function collectExcludedManagerIds(
  agentId: string,
  agents: readonly OwnerAgentDetail[],
): Set<string> {
  const excluded = new Set<string>([agentId]);
  const childrenByManager = new Map<string, string[]>();
  for (const agent of agents) {
    if (agent.reports_to) {
      const list = childrenByManager.get(agent.reports_to) ?? [];
      list.push(agent.id);
      childrenByManager.set(agent.reports_to, list);
    }
    if (agent.direct_report_ids.length > 0) {
      const list = childrenByManager.get(agent.id) ?? [];
      for (const reportId of agent.direct_report_ids) {
        if (!list.includes(reportId)) {
          list.push(reportId);
        }
      }
      childrenByManager.set(agent.id, list);
    }
  }
  const queue = [agentId];
  while (queue.length > 0) {
    const current = queue.shift()!;
    const children = childrenByManager.get(current) ?? [];
    for (const childId of children) {
      if (!excluded.has(childId)) {
        excluded.add(childId);
        queue.push(childId);
      }
    }
  }
  return excluded;
}

/** The fields of the Agent Settings dialog, as they are edited. */
interface AgentSettingsValues {
  name: string;
  role: string;
  teamId: string;
  runtime: RuntimeKind;
  hostId: string;
  availability: OwnerAgentStatus;
  chatAutonomyMode: ChatAutonomyMode;
  model: string;
  reportsTo: string;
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
    refetchInterval: 20_000,
    refetchIntervalInBackground: false,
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

  // Agent settings dialog state
  const [editingAgentId, setEditingAgentId] = useState<string | null>(null);
  // The fields as the dialog opened with them. What was changed in the dialog is told by
  // comparing with these, never with the roster: it is refetched while the dialog is open,
  // and a field left alone would then look edited and undo a change made elsewhere.
  const [openedSettings, setOpenedSettings] =
    useState<AgentSettingsValues | null>(null);
  const editingAgent =
    editingAgentId && agentsQuery.data
      ? (agentsQuery.data.agents.find((a) => a.id === editingAgentId) ?? null)
      : null;

  const agentModelsQuery = useQuery({
    queryKey: agentModelsQueryKey(editingAgent),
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
  const [editReportsTo, setEditReportsTo] = useState<string>("");
  const [editError, setEditError] = useState<string | null>(null);
  const [teamLeadError, setTeamLeadError] = useState<string | null>(null);
  const editingAgentIdRef = useRef<string | null>(null);
  const editingSessionRef = useRef(0);

  // Interactive agent chat drawer state (tracked by agent ID so live roster refreshes stay current)
  const [chatAgentId, setChatAgentId] = useState<string | null>(null);

  // Dedicated Hire Agent modal state
  const [hireModalOpen, setHireModalOpen] = useState(false);
  const [hireName, setHireName] = useState<string>("");
  const [hireRole, setHireRole] = useState<string>("");
  const [hireTeamId, setHireTeamId] = useState<string>("");
  const [hireReportsTo, setHireReportsTo] = useState<string>("");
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
    updateAgentMutation.reset();
    editingSessionRef.current += 1;
    editingAgentIdRef.current = agent.id;
    setEditingAgentId(agent.id);
    const initialAutonomy = agent.chat_autonomy_mode ?? "approval_required";
    const opened: AgentSettingsValues = {
      name: agent.name,
      role: resolveInitialRole(agent.role),
      teamId: agent.team_id,
      runtime: agent.runtime,
      hostId: agent.host_id ?? LOCAL_HOST_ID,
      availability: agent.status,
      chatAutonomyMode:
        initialAutonomy === "auto_approve" &&
        !supportsAutoApproveForRuntime(agent.runtime)
          ? "approval_required"
          : initialAutonomy,
      model: agent.model ?? "",
      reportsTo: agent.reports_to ?? "",
    };
    setOpenedSettings(opened);
    setEditName(opened.name);
    setEditRole(opened.role);
    setEditTeamId(opened.teamId);
    setEditRuntime(opened.runtime);
    setEditHostId(opened.hostId);
    setEditAvailability(opened.availability);
    setEditChatAutonomyMode(opened.chatAutonomyMode);
    setEditModel(opened.model);
    setEditReportsTo(opened.reportsTo);
    setEditError(null);
  }

  useEffect(() => {
    if (
      editingAgent?.active_execution &&
      editChatAutonomyMode === "auto_approve" &&
      editChatAutonomyMode !== openedSettings?.chatAutonomyMode &&
      !supportsAutoApproveForRuntime(editingAgent.runtime)
    ) {
      setEditChatAutonomyMode("approval_required");
    }
  }, [
    editingAgent?.active_execution,
    editingAgent?.runtime,
    editChatAutonomyMode,
    openedSettings?.chatAutonomyMode,
  ]);

  function cancelEditing() {
    editingSessionRef.current += 1;
    editingAgentIdRef.current = null;
    setEditingAgentId(null);
    setOpenedSettings(null);
    setEditError(null);
    if (initialAgentId)
      void navigate({ to: "/agents", search: {}, replace: true });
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
      availability?: OwnerAgentStatus;
      chat_autonomy_mode?: ChatAutonomyMode;
      model?: string;
      clear_model?: boolean;
      reports_to?: string;
      clear_reports_to?: boolean;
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
        reports_to: payload.reports_to,
        clear_reports_to: payload.clear_reports_to,
      }),
    onSuccess: (_res, variables) => {
      if (
        editingSessionRef.current === variables.sessionId &&
        editingAgentIdRef.current === variables.agent.id
      ) {
        cancelEditing();
      }
      void queryClient.invalidateQueries({ queryKey: ["agents-teams"] });
      void queryClient.invalidateQueries({ queryKey: ["hosts"] });
      void queryClient.invalidateQueries({ queryKey: ["agent-auth"] });
      void queryClient.invalidateQueries({ queryKey: agentModelsPrefixKey() });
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

  const updateTeamLeadMutation = useMutation({
    mutationFn: (payload: { teamId: string; leadAgentId: string | null }) =>
      api.updateTeam(
        payload.teamId,
        payload.leadAgentId
          ? { lead_agent_id: payload.leadAgentId }
          : { clear_lead_agent_id: true },
        { orgId: agentsQuery.data?.org_id },
      ),
    onSuccess: (updatedTeam) => {
      setTeamLeadError(null);
      queryClient.setQueryData<AgentsTeamsResponse>(
        ["agents-teams"],
        (prev) => {
          if (!prev) return prev;
          return {
            ...prev,
            teams: prev.teams.map((t) =>
              t.id === updatedTeam.id ? updatedTeam : t,
            ),
          };
        },
      );
      void queryClient.invalidateQueries({ queryKey: ["agents-teams"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
      void queryClient.invalidateQueries({ queryKey: ["comms-rooms"] });
    },
    onError: (err) => {
      setTeamLeadError(
        err instanceof ApiError
          ? err.message
          : "Failed to update team lead.",
      );
    },
  });

  // Invalidate in-flight modal sessions on unmount.
  useEffect(() => {
    return () => {
      editingSessionRef.current += 1;
      editingAgentIdRef.current = null;
      hireSessionRef.current += 1;
    };
  }, []);

  useEffect(() => {
    if (!hireModalOpen) return;
    function onKeyDown(event: KeyboardEvent) {
      if (event.key !== "Escape" || event.defaultPrevented) {
        return;
      }
      event.preventDefault();
      closeHireModal();
    }
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [hireModalOpen]);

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
        reports_to: hireReportsTo || undefined,
      },
    });
  }

  const data = agentsQuery.data;
  const agents = data?.agents ?? [];
  const teams = data?.teams ?? [];
  const agentsById = new Map(agents.map((a) => [a.id, a]));

  // Open a deep link once, without overwriting drafts on roster refresh.
  useEffect(() => {
    if (!initialAgentId) {
      autoOpenedAgentRef.current = null;
      return;
    }
    if (autoOpenedAgentRef.current === initialAgentId) return;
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
    (a) => agentActivity(a)?.status === "held",
  ).length;

  function renderAgentSettings(
    agent: OwnerAgentDetail,
    opened: AgentSettingsValues,
  ) {
    return (
      <ModalLayer
        key={agent.id}
        labelledBy="agent-settings-title"
        onDismiss={cancelEditing}
      >
        <div className="modal-dialog modal-dialog-wide">
          <div className="modal-head">
            <h2 id="agent-settings-title" className="modal-title">
              Agent Settings — {agent.name}
            </h2>
            <button
              type="button"
              className="btn btn-sm btn-ghost"
              onClick={cancelEditing}
            >
              Close
            </button>
          </div>
          <div className="modal-body">
            <div className="form-row-2">
              <div className="form-field">
                <label htmlFor={`name-${agent.id}`}>Name</label>
                <input
                  id={`name-${agent.id}`}
                  className="field-input inbox-field-control"
                  value={editName}
                  onChange={(e) => setEditName(e.target.value)}
                  placeholder="Agent display name"
                />
              </div>
              <div className="form-field">
                <div className="roster-label-row">
                  <label htmlFor={`role-${agent.id}`}>Role</label>
                  <button
                    type="button"
                    className="roster-inline-link"
                    onClick={() => void navigate({ to: "/settings" })}
                  >
                    Edit list
                  </button>
                </div>
                <select
                  id={`role-${agent.id}`}
                  className="field-select inbox-field-control"
                  value={editRole}
                  onChange={(e) => setEditRole(e.target.value)}
                >
                  {(prefs.agentRoles.includes(editRole)
                    ? prefs.agentRoles
                    : [
                        editRole,
                        ...prefs.agentRoles.filter(
                          (r) => r.toLowerCase() !== editRole.toLowerCase(),
                        ),
                      ]
                  ).map((roleOption) => (
                    <option key={roleOption} value={roleOption}>
                      {formatAgentRoleLabel(roleOption)}
                    </option>
                  ))}
                </select>
              </div>
            </div>

            <div className="form-row-2">
              <div className="form-field">
                <label htmlFor={`rt-${agent.id}`}>Harness</label>
                <select
                  id={`rt-${agent.id}`}
                  className="field-select inbox-field-control"
                  value={agent.active_execution ? agent.runtime : editRuntime}
                  disabled={Boolean(agent.active_execution)}
                  onChange={(e) => {
                    const nextRuntime = e.target.value as RuntimeKind;
                    setEditRuntime(nextRuntime);
                    if (
                      editChatAutonomyMode === "auto_approve" &&
                      !supportsAutoApproveForRuntime(nextRuntime)
                    ) {
                      setEditChatAutonomyMode("approval_required");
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
                <label htmlFor={`avail-${agent.id}`}>Availability</label>
                <select
                  id={`avail-${agent.id}`}
                  className="field-select inbox-field-control"
                  value={editAvailability}
                  onChange={(e) =>
                    setEditAvailability(e.target.value as OwnerAgentStatus)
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
                  <label htmlFor={`team-${agent.id}`}>Team</label>
                  <select
                    id={`team-${agent.id}`}
                    className="field-select inbox-field-control"
                    value={editTeamId}
                    disabled={Boolean(agent.active_execution)}
                    onChange={(e) => setEditTeamId(e.target.value)}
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
                  <label htmlFor={`host-${agent.id}`}>Assigned Host</label>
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
                  onChange={(e) => setEditHostId(e.target.value)}
                >
                  {(() => {
                    const effectiveHostId = agent.active_execution
                      ? (agent.host_id ?? LOCAL_HOST_ID)
                      : editHostId || LOCAL_HOST_ID;
                    return effectiveHostId &&
                      effectiveHostId !== LOCAL_HOST_ID &&
                      !hostsById.has(effectiveHostId) ? (
                      <option value={effectiveHostId}>
                        {agent.host_name ?? effectiveHostId} (Offline / Revoked)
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
                    <option value={LOCAL_HOST_ID}>Local Host (Online)</option>
                  )}
                </select>
              </div>
            </div>

            {agent.active_execution ? (
              <p className="roster-lock-hint">
                Team, Harness, and Assigned Host are locked while an execution
                is active or on hold. Name, availability, and model can still be
                updated.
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
                const liveModels = agentModelsQuery.data?.models ?? [];
                const modelCatalog = parseModelCatalog(liveModels);
                const persistedModel = opened.model.trim();
                const trimmedCurrent = editModel.trim();
                const selectedEntry = trimmedCurrent
                  ? resolveSelectedModel(modelCatalog, trimmedCurrent)
                  : null;
                const selectedBase = selectedEntry?.base ?? null;
                const selectedVariant = selectedEntry?.variant ?? null;
                const hasPersistedSynthetic =
                  persistedModel.length > 0 &&
                  !resolveSelectedModel(modelCatalog, persistedModel);
                const hasDraftSynthetic =
                  trimmedCurrent.length > 0 &&
                  trimmedCurrent !== persistedModel &&
                  !resolveSelectedModel(modelCatalog, trimmedCurrent);
                const hasSyntheticCurrent =
                  hasPersistedSynthetic || hasDraftSynthetic;
                const syntheticValueFor = (rawId: string) =>
                  modelCatalog.byBaseId.has(rawId)
                    ? `__synthetic__:${rawId}`
                    : rawId;
                const modelSelectValue = selectedBase
                  ? selectedBase.baseId
                  : trimmedCurrent
                    ? syntheticValueFor(trimmedCurrent)
                    : "";
                const pendingRuntimeChange =
                  !agent.active_execution && editRuntime !== opened.runtime;
                const draftHostId = editHostId.trim() || LOCAL_HOST_ID;
                const pendingHostChange =
                  !agent.active_execution &&
                  !pendingRuntimeChange &&
                  draftHostId !== opened.hostId;
                const allowlistActive = Boolean(
                  agentModelsQuery.data?.allowlist_active,
                );
                const modelStatus = agentModelsQuery.data?.status;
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
                const modelPickerDisabled =
                  pendingRuntimeChange ||
                  Boolean(blockedStatus) ||
                  (agentModelsQuery.isLoading &&
                    !agentModelsQuery.data &&
                    !trimmedCurrent &&
                    persistedModel.length === 0);
                const supportsEffort = Boolean(
                  selectedBase &&
                    selectedVariant &&
                    selectedBase.effortOptions.length > 0,
                );
                const supportsContext = Boolean(
                  selectedBase &&
                    selectedVariant &&
                    selectedBase.contextOptions.length > 0,
                );
                const supportsFast = Boolean(
                  selectedBase &&
                    selectedVariant &&
                    selectedBase.fastOptions.length > 0,
                );
                const extraDimensions =
                  selectedBase && selectedVariant
                    ? selectedBase.extraDimensions
                    : [];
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
                      <label htmlFor={`model-${agent.id}`}>Model</label>
                      <button
                        type="button"
                        className="inbox-btn roster-btn-sm"
                        disabled={
                          agentModelsQuery.isFetching || pendingRuntimeChange
                        }
                        onClick={() => void agentModelsQuery.refetch()}
                      >
                        {agentModelsQuery.isFetching
                          ? "Refreshing…"
                          : "Refresh"}
                      </button>
                    </div>
                    <select
                      id={`model-${agent.id}`}
                      className="field-select inbox-field-control"
                      value={modelSelectValue}
                      onChange={(e) => {
                        const nextVal = e.target.value;
                        if (!nextVal) {
                          setEditModel("");
                          return;
                        }
                        if (nextVal.startsWith("__synthetic__:")) {
                          setEditModel(nextVal.slice("__synthetic__:".length));
                          return;
                        }
                        const targetBase = modelCatalog.byBaseId.get(nextVal);
                        if (targetBase) {
                          if (selectedBase?.baseId === targetBase.baseId) {
                            return;
                          }
                          setEditModel(pickDefaultVariantForBase(targetBase).id);
                          return;
                        }
                        setEditModel(nextVal);
                      }}
                      disabled={modelPickerDisabled}
                    >
                      {blockedPlaceholder ? (
                        <option value="">{blockedPlaceholder}</option>
                      ) : allowlistActive ? (
                        !trimmedCurrent ? (
                          <option value="" disabled>
                            Select an allowed model…
                          </option>
                        ) : null
                      ) : (
                        <option value="">Default (harness default)</option>
                      )}
                      {hasPersistedSynthetic ? (
                        <option value={syntheticValueFor(persistedModel)}>
                          {persistedModel} (Current)
                        </option>
                      ) : null}
                      {hasDraftSynthetic ? (
                        <option value={syntheticValueFor(trimmedCurrent)}>
                          {editModel} (Current)
                        </option>
                      ) : null}
                      {modelCatalog.baseModels.map((base) => (
                        <option key={base.baseId} value={base.baseId}>
                          {base.displayName}
                          {base.isDefault ? " (default)" : ""}
                        </option>
                      ))}
                    </select>

                    <div
                      className="model-capabilities-grid"
                      aria-label="Model capabilities"
                    >
                      <div className="model-capability-field">
                        <label htmlFor={`model-effort-${agent.id}`}>
                          Effort Level
                        </label>
                        <select
                          id={`model-effort-${agent.id}`}
                          className="field-select inbox-field-control"
                          value={
                            supportsEffort
                              ? (selectedVariant!.effort ?? "")
                              : ""
                          }
                          disabled={modelPickerDisabled || !supportsEffort}
                          onChange={(e) => {
                            if (!selectedBase || !selectedVariant) return;
                            const resolved = resolveVariantForCapabilityChange(
                              selectedBase,
                              selectedVariant,
                              { kind: "effort", value: e.target.value },
                            );
                            setEditModel(resolved.id);
                          }}
                        >
                          {supportsEffort ? (
                            selectedBase!.effortOptions.map((opt) => (
                              <option key={opt.value} value={opt.value}>
                                {opt.label}
                              </option>
                            ))
                          ) : (
                            <option value="">Not supported</option>
                          )}
                        </select>
                      </div>

                      <div className="model-capability-field">
                        <label htmlFor={`model-context-${agent.id}`}>
                          Context Window
                        </label>
                        <select
                          id={`model-context-${agent.id}`}
                          className="field-select inbox-field-control"
                          value={
                            supportsContext
                              ? (selectedVariant!.context ?? "")
                              : ""
                          }
                          disabled={modelPickerDisabled || !supportsContext}
                          onChange={(e) => {
                            if (!selectedBase || !selectedVariant) return;
                            const resolved = resolveVariantForCapabilityChange(
                              selectedBase,
                              selectedVariant,
                              { kind: "context", value: e.target.value },
                            );
                            setEditModel(resolved.id);
                          }}
                        >
                          {supportsContext ? (
                            selectedBase!.contextOptions.map((opt) => (
                              <option key={opt.value} value={opt.value}>
                                {opt.label}
                              </option>
                            ))
                          ) : (
                            <option value="">Default</option>
                          )}
                        </select>
                      </div>

                      <div className="model-capability-field">
                        <label htmlFor={`model-fast-${agent.id}`}>
                          Fast Mode
                        </label>
                        <select
                          id={`model-fast-${agent.id}`}
                          className="field-select inbox-field-control"
                          value={
                            supportsFast
                              ? String(Boolean(selectedVariant!.fast))
                              : ""
                          }
                          disabled={modelPickerDisabled || !supportsFast}
                          onChange={(e) => {
                            if (!selectedBase || !selectedVariant) return;
                            const resolved = resolveVariantForCapabilityChange(
                              selectedBase,
                              selectedVariant,
                              {
                                kind: "fast",
                                value: e.target.value as "true" | "false",
                              },
                            );
                            setEditModel(resolved.id);
                          }}
                        >
                          {supportsFast ? (
                            selectedBase!.fastOptions.map((opt) => (
                              <option key={opt.value} value={opt.value}>
                                {opt.label}
                              </option>
                            ))
                          ) : (
                            <option value="">Not supported</option>
                          )}
                        </select>
                      </div>

                      {extraDimensions.map((dim) => (
                        <div
                          key={dim.key}
                          className="model-capability-field"
                        >
                          <label htmlFor={`model-extra-${dim.key}-${agent.id}`}>
                            {dim.label}
                          </label>
                          <select
                            id={`model-extra-${dim.key}-${agent.id}`}
                            className="field-select inbox-field-control"
                            value={selectedVariant!.extras[dim.key] ?? ""}
                            disabled={modelPickerDisabled}
                            onChange={(e) => {
                              if (!selectedBase || !selectedVariant) return;
                              const resolved =
                                resolveVariantForCapabilityChange(
                                  selectedBase,
                                  selectedVariant,
                                  {
                                    kind: "extra",
                                    key: dim.key,
                                    value: e.target.value,
                                  },
                                );
                              setEditModel(resolved.id);
                            }}
                          >
                            {dim.options.map((opt) => (
                              <option key={opt.value} value={opt.value}>
                                {opt.label}
                              </option>
                            ))}
                          </select>
                        </div>
                      ))}
                    </div>

                    {pendingRuntimeChange ? (
                      <span className="chat-hub-field-hint">
                        Save Harness changes first to discover models for the
                        new harness.
                      </span>
                    ) : agentModelsQuery.isLoading ? (
                      <span className="chat-hub-field-hint">
                        Loading models from {targetHostLabel}…
                      </span>
                    ) : agentModelsQuery.isError ? (
                      <span className="chat-hub-field-hint">
                        Unable to load live models from {targetHostLabel}. Click
                        Refresh to retry.
                      </span>
                    ) : agentModelsQuery.data?.status === "auth_required" ? (
                      <span className="chat-hub-field-hint">
                        Sign in to this agent&apos;s harness above to load
                        available models.
                      </span>
                    ) : agentModelsQuery.data?.status === "host_offline" ? (
                      <span className="chat-hub-field-hint">
                        Host {targetHostLabel} is offline. Reconnect
                        dispatch-host to load live models.
                      </span>
                    ) : agentModelsQuery.data?.status === "binary_missing" ? (
                      <span className="chat-hub-field-hint">
                        Install the harness CLI on {targetHostLabel} to discover
                        available models.
                      </span>
                    ) : agentModelsQuery.data?.status === "error" ? (
                      <span className="chat-hub-field-hint">
                        {agentModelsQuery.data.error ??
                          `Unable to discover models on ${targetHostLabel}.`}
                      </span>
                    ) : agentModelsQuery.data?.allowlist_active ? (
                      <span className="chat-hub-field-hint">
                        Filtered by organization model policy (
                        {liveModels.length} allowed).
                      </span>
                    ) : null}
                    {pendingHostChange ? (
                      <span className="chat-hub-field-hint">
                        Listed models reflect {targetHostLabel} until you save
                        the host change.
                      </span>
                    ) : null}
                  </>
                );
              })()}
            </div>

            {(() => {
              const effectiveRuntime: RuntimeKind = agent.active_execution
                ? agent.runtime
                : editRuntime;
              const effectiveAutonomyMode: ChatAutonomyMode =
                editChatAutonomyMode === "auto_approve" &&
                !supportsAutoApproveForRuntime(effectiveRuntime)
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
                    {getSupportedAutonomyModes(effectiveRuntime).map((opt) => (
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
              );
            })()}

            {(() => {
              const excludedIds = collectExcludedManagerIds(agent.id, agents);
              const eligibleManagers = agents.filter(
                (candidate) =>
                  !excludedIds.has(candidate.id) &&
                  (candidate.status === "active" ||
                    candidate.id === agent.reports_to),
              );
              return (
                <div className="form-field">
                  <label htmlFor={`reports-to-${agent.id}`}>Reports To</label>
                  <select
                    id={`reports-to-${agent.id}`}
                    className="field-select inbox-field-control"
                    value={editReportsTo}
                    onChange={(e) => setEditReportsTo(e.target.value)}
                  >
                    <option value="">(None — Root / Executive)</option>
                    {eligibleManagers.map((candidate) => (
                      <option key={candidate.id} value={candidate.id}>
                        {candidate.name} —{" "}
                        {formatAgentRoleLabel(candidate.role)} (
                        {candidate.team_name})
                      </option>
                    ))}
                  </select>
                </div>
              );
            })()}

            {editError ? (
              <div className="form-error" role="alert">
                {editError}
              </div>
            ) : null}
          </div>
          <div className="modal-footer">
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
                const hasActiveExec = Boolean(agent.active_execution);
                const trimmedHost = editHostId.trim();
                const nextEffectiveHost = trimmedHost || LOCAL_HOST_ID;
                const hostChanged = nextEffectiveHost !== opened.hostId;
                const runtimeChanged = editRuntime !== opened.runtime;
                const willSwitchRuntime = !hasActiveExec && runtimeChanged;
                const effectiveRuntime: RuntimeKind = hasActiveExec
                  ? agent.runtime
                  : editRuntime;
                const effectiveAutonomyMode: ChatAutonomyMode =
                  editChatAutonomyMode === "auto_approve" &&
                  !supportsAutoApproveForRuntime(effectiveRuntime)
                    ? "approval_required"
                    : editChatAutonomyMode;
                // The server refuses any change that would leave the agent in a mode its
                // harness cannot run.
                const savedAutonomyUnsupported =
                  agent.chat_autonomy_mode === "auto_approve" &&
                  !supportsAutoApproveForRuntime(
                    willSwitchRuntime ? editRuntime : agent.runtime,
                  );
                const autonomyChanged =
                  editChatAutonomyMode !== opened.chatAutonomyMode ||
                  savedAutonomyUnsupported;
                const prevModel = opened.model.trim();
                const trimmedModel = editModel.trim();
                const modelChanged = trimmedModel !== prevModel;
                const prevReportsTo = opened.reportsTo;
                const nextReportsTo = editReportsTo.trim();
                const reportsToChanged = nextReportsTo !== prevReportsTo;
                updateAgentMutation.mutate({
                  agent,
                  sessionId: editingSessionRef.current,
                  name: trimmedName !== opened.name ? trimmedName : undefined,
                  role:
                    trimmedRole && trimmedRole !== opened.role
                      ? trimmedRole
                      : undefined,
                  team_id:
                    !hasActiveExec && editTeamId && editTeamId !== opened.teamId
                      ? editTeamId
                      : undefined,
                  runtime_kind:
                    !hasActiveExec && runtimeChanged ? editRuntime : undefined,
                  host_id:
                    !hasActiveExec && hostChanged && trimmedHost.length > 0
                      ? trimmedHost
                      : undefined,
                  clear_host_id:
                    !hasActiveExec &&
                    hostChanged &&
                    trimmedHost.length === 0 &&
                    Boolean(agent.host_id),
                  availability:
                    editAvailability !== opened.availability
                      ? editAvailability
                      : undefined,
                  chat_autonomy_mode: autonomyChanged
                    ? effectiveAutonomyMode
                    : undefined,
                  model:
                    !willSwitchRuntime && modelChanged && trimmedModel.length > 0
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
                  reports_to:
                    reportsToChanged && nextReportsTo.length > 0
                      ? nextReportsTo
                      : undefined,
                  clear_reports_to:
                    reportsToChanged &&
                    nextReportsTo.length === 0 &&
                    prevReportsTo.length > 0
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
              Cancel
            </button>
          </div>
        </div>
      </ModalLayer>
    );
  }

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
              const defaultTeam = teams[0];
              const defaultLead =
                defaultTeam?.lead_agent_id &&
                agentsById.get(defaultTeam.lead_agent_id)?.status === "active"
                  ? defaultTeam.lead_agent_id
                  : "";
              setHireName("");
              setHireRole(prefs.agentRoles[0] ?? "Engineer");
              setHireTeamId(defaultTeam?.id ?? "");
              setHireReportsTo(defaultLead);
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

      {teamLeadError ? (
        <div className="form-error" role="alert">
          {teamLeadError}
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
            const teamLead = team.lead_agent_id
              ? agentsById.get(team.lead_agent_id)
              : undefined;
            const eligibleTeamLeads = teamAgents.filter(
              (a) => a.status === "active" || a.id === team.lead_agent_id,
            );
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
                    <span
                      className={`agents-team-lead-badge${teamLead ? "" : " is-unset"}`}
                    >
                      {teamLead
                        ? `Team Lead: ${teamLead.name}`
                        : "No Team Lead"}
                    </span>
                  </div>
                  <div className="agents-team-stats">
                    <label className="agents-team-lead-control">
                      <span className="sr-only">
                        Team Lead for {team.name}
                      </span>
                      <select
                        className="field-select agents-team-lead-select"
                        aria-label={`Team Lead for ${team.name}`}
                        value={team.lead_agent_id ?? ""}
                        disabled={updateTeamLeadMutation.isPending}
                        onChange={(e) => {
                          const nextLead = e.target.value || null;
                          updateTeamLeadMutation.mutate({
                            teamId: team.id,
                            leadAgentId: nextLead,
                          });
                        }}
                      >
                        <option value="">(No lead)</option>
                        {eligibleTeamLeads.map((candidate) => (
                          <option key={candidate.id} value={candidate.id}>
                            Lead: {candidate.name}
                          </option>
                        ))}
                      </select>
                    </label>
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
                      const activity = agentActivity(agent);
                      const activityStatus =
                        activity && describeLiveActivityStatus(activity.status);
                      const activityTarget =
                        activity && liveActivityTarget(activity);
                      const isHold = activityStatus?.tone === "danger";
                      const elapsed = formatElapsedCompact(
                        activity?.started_at,
                      );

                      return (
                        <article
                          key={agent.id}
                          className={`roster-card${
                            isHold
                              ? " roster-card-hold"
                              : agent.presence === "busy"
                                ? " roster-card-busy"
                                : agent.presence === "idle"
                                  ? " roster-card-idle"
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
                                  {formatAgentRoleLabel(agent.role)}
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
                                  title={`Configure ${formatRuntimeLabel(agent.runtime)} on ${agent.host_name ?? "Local Host"}`}
                                  onClick={() => startEditing(agent)}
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

                          {activity && activityStatus ? (
                            <button
                              type="button"
                              className={`roster-exec-card tone-${activityStatus.tone}`}
                              disabled={!activityTarget}
                              onClick={() => {
                                if (activityTarget) {
                                  void navigate(activityTarget);
                                }
                              }}
                            >
                              <div className="roster-exec-top">
                                <span className="roster-exec-status">
                                  <span
                                    className="roster-exec-dot"
                                    aria-hidden="true"
                                  />
                                  {activityStatus.label}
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
                                <span className="roster-exec-source">
                                  <ActivityKindIcon kind={activity.kind} />
                                  {LIVE_ACTIVITY_KIND_LABELS[activity.kind]}
                                  {" · "}
                                </span>
                                <span>{activity.title}</span>
                              </div>
                              {activity.hold_reason ? (
                                <div className="roster-exec-hold-reason">
                                  {activity.hold_reason}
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
                                {agent.model
                                  ? formatModelDisplayLabel(agent.model)
                                  : "Default"}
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
                                <dd>
                                  <SensitiveText
                                    value={agent.harness_account_hint}
                                    label={`${agent.name} account`}
                                  />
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
                              Configure
                            </button>
                          </div>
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

      {editingAgent &&
        openedSettings &&
        renderAgentSettings(editingAgent, openedSettings)}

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
                        {formatAgentRoleLabel(roleOption)}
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
                      onChange={(e) => {
                        const nextTeamId = e.target.value;
                        setHireTeamId(nextTeamId);
                        const nextTeam = teams.find(
                          (t) => t.id === nextTeamId,
                        );
                        const nextLead =
                          nextTeam?.lead_agent_id &&
                          agentsById.get(nextTeam.lead_agent_id)?.status ===
                            "active"
                            ? nextTeam.lead_agent_id
                            : "";
                        setHireReportsTo(nextLead);
                      }}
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
                <label htmlFor="hire-reports-to">Reports To (optional)</label>
                <select
                  id="hire-reports-to"
                  className="field-select inbox-field-control"
                  value={hireReportsTo}
                  onChange={(e) => setHireReportsTo(e.target.value)}
                >
                  <option value="">(None — Root / Executive)</option>
                  {agents
                    .filter((candidate) => candidate.status === "active")
                    .map((candidate) => (
                      <option key={candidate.id} value={candidate.id}>
                        {candidate.name} —{" "}
                        {formatAgentRoleLabel(candidate.role)} (
                        {candidate.team_name})
                      </option>
                    ))}
                </select>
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
          subheading={`${formatAgentRoleLabel(chatAgent.role)} · ${formatRuntimeLabel(chatAgent.runtime)}${chatAgent.model ? ` · ${formatModelDisplayLabel(chatAgent.model)}` : ""}`}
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
          onOpenCommsRoom={(roomId) => {
            setChatAgentId(null);
            void navigate({ to: "/comms", search: { room: roomId } });
          }}
          onClose={() => setChatAgentId(null)}
        />
      ) : null}
    </div>
  );
}
