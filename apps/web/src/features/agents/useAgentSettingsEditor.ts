import { useCallback, useEffect, useRef, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import type { useNavigate } from "@tanstack/react-router";
import { ApiError } from "../../api/client";
import { useWorkspaceApi } from "../../api/workspace";
import {
  agentModelsPrefixKey,
  agentModelsQueryKey,
  LOCAL_HOST_ID,
} from "../../lib/agentModelsQuery";
import type {
  AgentsTeamsResponse,
  ChatAutonomyMode,
  OwnerAgentDetail,
  OwnerAgentStatus,
  RuntimeKind,
} from "../../types";
import { resolveInitialRole, type AgentSettingsValues } from "./agentSettings";

interface UpdateAgentPayload {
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
}

/**
 * The state and requests of the Agent Settings dialog. The view owns them, not the dialog, so
 * that a request in flight outlives the dialog being closed and opened again.
 */
export function useAgentSettingsEditor({
  data,
  agents,
  agentRoles,
  initialAgentId,
  navigate,
}: {
  data: AgentsTeamsResponse | undefined;
  agents: readonly OwnerAgentDetail[];
  agentRoles: readonly string[];
  initialAgentId?: string;
  navigate: ReturnType<typeof useNavigate>;
}) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();

  // Agent settings dialog state
  const [editingAgentId, setEditingAgentId] = useState<string | null>(null);
  // The fields as the dialog opened with them. What was changed in the dialog is told by
  // comparing with these, never with the roster: it is refetched while the dialog is open,
  // and a field left alone would then look edited and undo a change made elsewhere.
  const [openedSettings, setOpenedSettings] =
    useState<AgentSettingsValues | null>(null);
  const editingAgent =
    editingAgentId && data
      ? (data.agents.find((a) => a.id === editingAgentId) ?? null)
      : null;

  const agentModelsQuery = useQuery({
    queryKey: agentModelsQueryKey(editingAgent),
    queryFn: ({ signal }) =>
      api.listAgentModels(editingAgent!.id, data?.org_id, signal),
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
  // The mode the owner picked in the dialog, or null while they have not. It then follows the
  // roster instead of what the dialog opened with: that may since have been narrowed elsewhere,
  // and saving something else must never widen it again.
  const [pickedAutonomyMode, setPickedAutonomyMode] =
    useState<ChatAutonomyMode | null>(null);
  const [editModel, setEditModel] = useState<string>("");
  const [editReportsTo, setEditReportsTo] = useState<string>("");
  const [editError, setEditError] = useState<string | null>(null);
  const editingAgentIdRef = useRef<string | null>(null);
  const editingSessionRef = useRef(0);
  const autoOpenedAgentRef = useRef<string | null>(null);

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
    mutationFn: (payload: UpdateAgentPayload) =>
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
  const { reset: resetAgentUpdate } = updateAgentMutation;

  const startEditing = useCallback(
    (agent: OwnerAgentDetail) => {
      resetAgentUpdate();
      editingSessionRef.current += 1;
      editingAgentIdRef.current = agent.id;
      setEditingAgentId(agent.id);
      const opened: AgentSettingsValues = {
        name: agent.name,
        role: resolveInitialRole(agent.role, agentRoles),
        teamId: agent.team_id,
        runtime: agent.runtime,
        hostId: agent.host_id ?? LOCAL_HOST_ID,
        availability: agent.status,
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
      setPickedAutonomyMode(null);
      setEditModel(opened.model);
      setEditReportsTo(opened.reportsTo);
      setEditError(null);
    },
    [agentRoles, resetAgentUpdate],
  );

  // Invalidate in-flight modal sessions on unmount.
  useEffect(() => {
    return () => {
      editingSessionRef.current += 1;
      editingAgentIdRef.current = null;
    };
  }, []);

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
  }, [agents, initialAgentId, startEditing]);

  /** Sends the changes on behalf of the dialog that is open now. */
  function submitAgentUpdate(payload: Omit<UpdateAgentPayload, "sessionId">) {
    updateAgentMutation.mutate({
      ...payload,
      sessionId: editingSessionRef.current,
    });
  }

  return {
    editingAgent,
    openedSettings,
    agentModelsQuery,
    editName,
    setEditName,
    editRole,
    setEditRole,
    editTeamId,
    setEditTeamId,
    editRuntime,
    setEditRuntime,
    editHostId,
    setEditHostId,
    editAvailability,
    setEditAvailability,
    pickedAutonomyMode,
    setPickedAutonomyMode,
    editModel,
    setEditModel,
    editReportsTo,
    setEditReportsTo,
    editError,
    setEditError,
    startEditing,
    cancelEditing,
    submitAgentUpdate,
    isSaving: updateAgentMutation.isPending,
  };
}

export type AgentSettingsEditor = ReturnType<typeof useAgentSettingsEditor>;
