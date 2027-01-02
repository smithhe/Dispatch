import {
  useCallback,
  useEffect,
  useMemo,
  useState,
  type FormEvent,
  type MutableRefObject,
} from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { ApiError } from "../../../api/client";
import { useWorkspaceApi } from "../../../api/workspace";
import { allowedAutonomyStepDownOptions } from "../../../lib/chatRuntime";
import { patchQueriesData } from "../../../lib/queryRefresher";
import type {
  AgentChatSessionDetailResponse,
  ChatAutonomyMode,
  ChatScopeKind,
  ChatSessionListResponse,
  OwnerAgentDetail,
} from "../../../types";
import {
  compareChatSessions,
  type FocusComposerRequest,
} from "./chatPanelModel";

export interface UseChatPanelNewSessionOptions {
  orgId?: string;
  scopeKind?: ChatScopeKind;
  productId?: string;
  projectId?: string;
  ticketId?: string;
  listFilterAgentId?: string;
  defaultAgentId?: string;
  defaultPinned: boolean;
  isScopeArchived: boolean;
  includeArchived: boolean;
  hideSessionRail: boolean;
  sessionsQueryKey: readonly unknown[];
  sessionsOrgId?: string;
  agentsOrgId?: string;
  selectableAgents: OwnerAgentDetail[];
  interactionEpochRef: MutableRefObject<number>;
  onOpenNewChat?: () => void;
  onBeforeOpenNewForm: () => void;
  onSessionCreated: (sessionId: string) => void;
}

export function useChatPanelNewSession({
  orgId,
  scopeKind,
  productId,
  projectId,
  ticketId,
  listFilterAgentId,
  defaultAgentId,
  defaultPinned,
  isScopeArchived,
  includeArchived,
  hideSessionRail,
  sessionsQueryKey,
  sessionsOrgId,
  agentsOrgId,
  selectableAgents,
  interactionEpochRef,
  onOpenNewChat,
  onBeforeOpenNewForm,
  onSessionCreated,
}: UseChatPanelNewSessionOptions) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();

  // + New Chat inline creator state
  const [creatingNew, setCreatingNew] = useState(false);
  const [internalFocusRequest, setInternalFocusRequest] =
    useState<FocusComposerRequest | null>(null);
  const [newAgentId, setNewAgentId] = useState<string>(defaultAgentId ?? "");
  const [newTitle, setNewTitle] = useState("");
  const [newPinned, setNewPinned] = useState(defaultPinned);
  const [newRepo, setNewRepo] = useState("");
  const [newBaseRef, setNewBaseRef] = useState("");
  const [newAutonomyOverride, setNewAutonomyOverride] = useState<
    ChatAutonomyMode | ""
  >("");
  const [createError, setCreateError] = useState<string | null>(null);

  // Keep default agent selection synchronized as agents load.
  useEffect(() => {
    if (selectableAgents.length === 0) {
      if (newAgentId !== "") {
        setNewAgentId("");
      }
      return;
    }
    if (
      newAgentId &&
      selectableAgents.some((agent) => agent.id === newAgentId)
    ) {
      return;
    }
    if (
      defaultAgentId &&
      selectableAgents.some((agent) => agent.id === defaultAgentId)
    ) {
      setNewAgentId(defaultAgentId);
      return;
    }
    const firstSelectable = selectableAgents[0];
    if (firstSelectable) {
      setNewAgentId(firstSelectable.id);
    }
  }, [defaultAgentId, newAgentId, selectableAgents]);

  const resetNewSessionForm = useCallback(() => {
    setCreatingNew(false);
    setCreateError(null);
    setNewTitle("");
    setNewPinned(defaultPinned);
    setNewRepo("");
    setNewBaseRef("");
    setNewAutonomyOverride("");
    setNewAgentId(defaultAgentId ?? "");
  }, [defaultAgentId, defaultPinned]);

  function openNewChatForm() {
    if (onOpenNewChat) {
      onOpenNewChat();
      return;
    }
    interactionEpochRef.current += 1;
    onBeforeOpenNewForm();
    setCreateError(null);
    setNewTitle("");
    setNewPinned(defaultPinned);
    setNewRepo("");
    setNewBaseRef("");
    setNewAutonomyOverride("");
    if (
      defaultAgentId &&
      selectableAgents.some((a) => a.id === defaultAgentId)
    ) {
      setNewAgentId(defaultAgentId);
    } else if (
      (!newAgentId || !selectableAgents.some((a) => a.id === newAgentId)) &&
      selectableAgents[0]
    ) {
      setNewAgentId(selectableAgents[0].id);
    } else if (selectableAgents.length === 0) {
      setNewAgentId("");
    }
    setCreatingNew(true);
  }

  function cancelNewChatForm() {
    setCreatingNew(false);
    setCreateError(null);
  }

  const createSessionMutation = useMutation({
    mutationFn: (payload: {
      epoch: number;
      requestOrgId: string | null;
      agent_id: string;
      title?: string;
      pinned: boolean;
      repository?: string;
      base_ref?: string;
      autonomy_override?: ChatAutonomyMode;
    }) =>
      api.createChatSession({
        org_id: payload.requestOrgId ?? sessionsOrgId ?? agentsOrgId,
        agent_id: payload.agent_id,
        scope_kind: scopeKind ?? "workspace",
        product_id:
          scopeKind && scopeKind !== "workspace" ? productId : undefined,
        project_id:
          scopeKind === "project" || scopeKind === "ticket"
            ? projectId
            : undefined,
        ticket_id: scopeKind === "ticket" ? ticketId : undefined,
        title: payload.title,
        pinned: payload.pinned,
        repository: payload.repository,
        base_ref: payload.base_ref,
        autonomy_override: payload.autonomy_override,
      }),
    onSuccess: (created, variables) => {
      queryClient.setQueryData<AgentChatSessionDetailResponse>(
        ["chat-session-detail", created.session.id, variables.requestOrgId],
        created,
      );
      const matchesCurrentList =
        interactionEpochRef.current === variables.epoch &&
        (!orgId || created.session.org_id === orgId) &&
        (!listFilterAgentId ||
          created.session.agent_id === listFilterAgentId) &&
        (!scopeKind || created.session.scope_kind === scopeKind) &&
        (!productId || created.session.product_id === productId) &&
        (!projectId || created.session.project_id === projectId) &&
        (!ticketId || created.session.ticket_id === ticketId) &&
        (includeArchived || created.session.status === "active");
      if (matchesCurrentList && !hideSessionRail) {
        // Starts a list that has not loaded with the new chat. One that has is only patched.
        queryClient.setQueryData<ChatSessionListResponse>(
          sessionsQueryKey,
          (prev) =>
            prev
              ? undefined
              : {
                  org_id: created.session.org_id,
                  sessions: [created.session],
                },
        );
        patchQueriesData<ChatSessionListResponse>(
          queryClient,
          { queryKey: sessionsQueryKey, exact: true },
          (prev) =>
            prev
              ? {
                  ...prev,
                  org_id: prev.org_id ?? created.session.org_id,
                  sessions: [
                    created.session,
                    ...prev.sessions.filter((s) => s.id !== created.session.id),
                  ].sort(compareChatSessions),
                }
              : prev,
        );
      }
      void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
      if (interactionEpochRef.current !== variables.epoch) {
        return;
      }
      setCreateError(null);
      setCreatingNew(false);
      setNewTitle("");
      setNewRepo("");
      setNewBaseRef("");
      setNewAutonomyOverride("");
      onSessionCreated(created.session.id);
      setInternalFocusRequest((prev) => ({
        sessionId: created.session.id,
        seq: (prev?.seq ?? 0) + 1,
      }));
    },
    onError: (err, variables) => {
      if (interactionEpochRef.current !== variables.epoch) {
        return;
      }
      setCreateError(
        err instanceof ApiError
          ? err.message
          : "Failed to create agent chat session.",
      );
    },
  });

  const selectedNewAgent = useMemo(
    () => selectableAgents.find((agent) => agent.id === newAgentId) ?? null,
    [newAgentId, selectableAgents],
  );
  const selectedAgentIsEligible = selectedNewAgent !== null;
  const allowedStepDownOptions = useMemo(
    () =>
      allowedAutonomyStepDownOptions(
        selectedNewAgent?.chat_autonomy_mode,
        selectedNewAgent?.runtime,
      ),
    [selectedNewAgent?.chat_autonomy_mode, selectedNewAgent?.runtime],
  );

  function handleCreateSubmit(event: FormEvent) {
    event.preventDefault();
    if (isScopeArchived || createSessionMutation.isPending) {
      return;
    }
    if (!selectedAgentIsEligible) {
      setCreateError("Select an active attached agent to start a chat.");
      return;
    }
    setCreateError(null);
    const canAttachWorktreeInPanel = Boolean(
      scopeKind && scopeKind !== "workspace" && productId,
    );
    createSessionMutation.mutate({
      epoch: interactionEpochRef.current,
      requestOrgId: orgId ?? null,
      agent_id: newAgentId,
      title: newTitle.trim() || undefined,
      pinned: newPinned,
      repository: canAttachWorktreeInPanel
        ? newRepo.trim() || undefined
        : undefined,
      base_ref:
        canAttachWorktreeInPanel && newRepo.trim() && newBaseRef.trim()
          ? newBaseRef.trim()
          : undefined,
      autonomy_override: newAutonomyOverride || undefined,
    });
  }

  return {
    creatingNew,
    setCreatingNew,
    internalFocusRequest,
    newAgentId,
    setNewAgentId,
    newTitle,
    setNewTitle,
    newPinned,
    setNewPinned,
    newRepo,
    setNewRepo,
    newBaseRef,
    setNewBaseRef,
    newAutonomyOverride,
    setNewAutonomyOverride,
    createError,
    setCreateError,
    selectedNewAgent,
    selectedAgentIsEligible,
    allowedStepDownOptions,
    isCreatePending: createSessionMutation.isPending,
    openNewChatForm,
    cancelNewChatForm,
    handleCreateSubmit,
    resetNewSessionForm,
  };
}
