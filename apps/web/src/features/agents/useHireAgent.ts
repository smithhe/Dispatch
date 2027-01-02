import {
  useCallback,
  useEffect,
  useRef,
  useState,
  type FormEvent,
} from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { ApiError } from "../../api/client";
import { useWorkspaceApi } from "../../api/workspace";
import { LOCAL_HOST_ID } from "../../lib/agentModelsQuery";
import type {
  AgentsTeamsResponse,
  ChatAutonomyMode,
  OwnerAgentDetail,
  OwnerTeamItem,
  RuntimeKind,
} from "../../types";

/**
 * The state and request of the Hire Agent dialog. The view owns them, not the dialog, so that
 * a request in flight outlives the dialog being closed and opened again.
 */
export function useHireAgent({
  orgId,
  teams,
  agentsById,
  agentRoles,
  onHired,
}: {
  orgId: string | undefined;
  teams: readonly OwnerTeamItem[];
  agentsById: ReadonlyMap<string, OwnerAgentDetail>;
  agentRoles: readonly string[];
  onHired: (agent: OwnerAgentDetail) => void;
}) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();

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

  function openHireModal() {
    hireSessionRef.current += 1;
    const defaultTeam = teams[0];
    const defaultLead =
      defaultTeam?.lead_agent_id &&
      agentsById.get(defaultTeam.lead_agent_id)?.status === "active"
        ? defaultTeam.lead_agent_id
        : "";
    setHireName("");
    setHireRole(agentRoles[0] ?? "Engineer");
    setHireTeamId(defaultTeam?.id ?? "");
    setHireReportsTo(defaultLead);
    setHireHostId(LOCAL_HOST_ID);
    setHireRuntime("codex");
    setHireChatAutonomyMode("approval_required");
    setHireError(null);
    setHireModalOpen(true);
  }

  const closeHireModal = useCallback(() => {
    hireSessionRef.current += 1;
    setHireModalOpen(false);
    setHireError(null);
  }, []);

  // Invalidate in-flight modal sessions on unmount.
  useEffect(() => {
    return () => {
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
  }, [hireModalOpen, closeHireModal]);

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
        onHired(res);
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
        org_id: orgId,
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

  return {
    hireModalOpen,
    openHireModal,
    closeHireModal,
    hireName,
    setHireName,
    hireRole,
    setHireRole,
    hireTeamId,
    setHireTeamId,
    hireReportsTo,
    setHireReportsTo,
    hireHostId,
    setHireHostId,
    hireRuntime,
    setHireRuntime,
    hireChatAutonomyMode,
    setHireChatAutonomyMode,
    hireError,
    hireBanner,
    setHireBanner,
    handleHireSubmit,
    isHiring: hireMutation.isPending,
  };
}

export type HireAgentForm = ReturnType<typeof useHireAgent>;
