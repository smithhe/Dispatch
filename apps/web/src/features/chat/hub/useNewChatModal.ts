import { useEffect, useRef, useState, type FormEvent } from "react";
import { useMutation, useQueryClient, type QueryKey } from "@tanstack/react-query";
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
  OwnerProductDetail,
  OwnerProjectDetail,
  OwnerTicketSummary,
  RuntimeKind,
  RuntimeProviderItem,
} from "../../../types";

/**
 * Form state, focus refs, and create-session mutation behind the `+ New Chat`
 * modal. Call this from ChatHubView rather than inside the modal so in-flight
 * creates survive close/reopen identically.
 */
export function useNewChatModal({
  sessionsQueryKey,
  orgId,
  selectableAgents,
  products,
  projects,
  tickets,
  providersByRuntime,
  agentFilter,
  productFilter,
  projectFilter,
  ticketFilter,
  onBeforeOpen,
  onCreated,
}: {
  sessionsQueryKey: QueryKey;
  orgId: string | undefined;
  selectableAgents: readonly OwnerAgentDetail[];
  products: readonly OwnerProductDetail[];
  projects: readonly OwnerProjectDetail[];
  tickets: readonly OwnerTicketSummary[];
  providersByRuntime: ReadonlyMap<RuntimeKind, RuntimeProviderItem>;
  agentFilter: string;
  productFilter: string;
  projectFilter: string;
  ticketFilter: string;
  onBeforeOpen: () => void;
  onCreated: (sessionId: string) => void;
}) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();

  const [newChatOpen, setNewChatOpen] = useState(false);
  const [newAgentId, setNewAgentId] = useState("");
  const [newScopeKind, setNewScopeKind] = useState<ChatScopeKind>("workspace");
  const [newProductId, setNewProductId] = useState("");
  const [newProjectId, setNewProjectId] = useState("");
  const [newTicketId, setNewTicketId] = useState("");
  const [newTitle, setNewTitle] = useState("");
  const [newPinned, setNewPinned] = useState(false);
  const [newAttachWorktree, setNewAttachWorktree] = useState(false);
  const [newRepo, setNewRepo] = useState("");
  const [newBaseRef, setNewBaseRef] = useState("");
  const [newAutonomyOverride, setNewAutonomyOverride] = useState<
    ChatAutonomyMode | ""
  >("");
  const [newChatError, setNewChatError] = useState<string | null>(null);
  const newChatTriggerRef = useRef<HTMLButtonElement | null>(null);
  const modalAgentSelectRef = useRef<HTMLSelectElement | null>(null);

  function closeNewChatModal() {
    setNewChatOpen(false);
    setNewChatError(null);
    window.setTimeout(() => {
      newChatTriggerRef.current?.focus();
    }, 0);
  }

  function dismissNewChatModal() {
    setNewChatOpen(false);
  }

  useEffect(() => {
    if (newChatOpen) {
      modalAgentSelectRef.current?.focus();
    }
  }, [newChatOpen]);

  // The modal can open before agents load, as when started from Groups.
  const firstSelectableAgentId = selectableAgents[0]?.id;
  useEffect(() => {
    if (newChatOpen && !newAgentId && firstSelectableAgentId) {
      setNewAgentId(firstSelectableAgentId);
    }
  }, [firstSelectableAgentId, newAgentId, newChatOpen]);

  const createSessionMutation = useMutation({
    mutationFn: (body: Parameters<typeof api.createChatSession>[0]) =>
      api.createChatSession(body),
    onSuccess: (created) => {
      queryClient.setQueryData<AgentChatSessionDetailResponse>(
        ["chat-session-detail", created.session.id, null],
        created,
      );
      // Starts a list that has not loaded with the new chat. One that has is only patched.
      queryClient.setQueryData<ChatSessionListResponse>(
        sessionsQueryKey,
        (prev) =>
          prev
            ? undefined
            : { org_id: created.session.org_id, sessions: [created.session] },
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
                ],
              }
            : prev,
      );
      void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
      setNewChatOpen(false);
      setNewChatError(null);
      onCreated(created.session.id);
    },
    onError: (err) => {
      setNewChatError(
        err instanceof ApiError
          ? err.message
          : "Failed to create chat session.",
      );
    },
  });

  function openNewChatModal() {
    onBeforeOpen();
    setNewChatError(null);
    setNewTitle("");
    setNewPinned(false);
    setNewAttachWorktree(false);
    setNewRepo("");
    setNewBaseRef("");
    setNewAutonomyOverride("");
    const defaultAgent =
      (agentFilter &&
        selectableAgents.find((a) => a.id === agentFilter)?.id) ||
      selectableAgents[0]?.id ||
      "";
    setNewAgentId(defaultAgent);
    if (ticketFilter) {
      setNewScopeKind("ticket");
      setNewTicketId(ticketFilter);
      const tkt = tickets.find((t) => t.id === ticketFilter);
      setNewProductId(tkt?.product_id ?? productFilter);
      setNewProjectId(tkt?.project_id ?? projectFilter);
    } else if (projectFilter) {
      setNewScopeKind("project");
      setNewProjectId(projectFilter);
      const proj = projects.find((p) => p.id === projectFilter);
      setNewProductId(proj?.product_id ?? productFilter);
      setNewTicketId("");
    } else if (productFilter) {
      setNewScopeKind("product");
      setNewProductId(productFilter);
      setNewProjectId("");
      setNewTicketId("");
    } else {
      setNewScopeKind("workspace");
      setNewProductId("");
      setNewProjectId("");
      setNewTicketId("");
    }
    setNewChatOpen(true);
  }

  function handleCreateChatSubmit(event: FormEvent) {
    event.preventDefault();
    if (createSessionMutation.isPending) return;
    if (!newAgentId) {
      setNewChatError("Select an active agent to start a chat.");
      return;
    }
    if (newScopeKind === "product" && !newProductId) {
      setNewChatError("Select a Product for a product-scoped chat.");
      return;
    }
    if (newScopeKind === "project" && !newProjectId) {
      setNewChatError("Select a Project for a project-scoped chat.");
      return;
    }
    if (newScopeKind === "ticket" && !newTicketId) {
      setNewChatError("Select a Ticket for a ticket-scoped chat.");
      return;
    }
    const canBindWorktree = newScopeKind !== "workspace";
    const repoTrimmed =
      canBindWorktree && newAttachWorktree ? newRepo.trim() : "";
    const baseTrimmed =
      canBindWorktree && newAttachWorktree && repoTrimmed
        ? newBaseRef.trim()
        : "";
    if (canBindWorktree && newAttachWorktree && !repoTrimmed) {
      setNewChatError(
        "Enter a repository (<owner>/<repo>) or disable worktree binding.",
      );
      return;
    }
    setNewChatError(null);

    const selectedProject = projects.find((p) => p.id === newProjectId);
    const selectedTicket = tickets.find((t) => t.id === newTicketId);
    const resolvedProductId =
      newScopeKind === "product"
        ? newProductId
        : newScopeKind === "project"
          ? (selectedProject?.product_id ?? (newProductId || undefined))
          : newScopeKind === "ticket"
            ? (selectedTicket?.product_id ?? (newProductId || undefined))
            : undefined;
    const resolvedProjectId =
      newScopeKind === "project"
        ? newProjectId
        : newScopeKind === "ticket"
          ? (selectedTicket?.project_id ?? (newProjectId || undefined))
          : undefined;

    createSessionMutation.mutate({
      org_id: orgId,
      agent_id: newAgentId,
      scope_kind: newScopeKind,
      product_id: resolvedProductId,
      project_id: resolvedProjectId,
      ticket_id: newScopeKind === "ticket" ? newTicketId : undefined,
      title: newTitle.trim() || undefined,
      pinned: newPinned,
      repository: repoTrimmed || undefined,
      base_ref: baseTrimmed || undefined,
      autonomy_override: newAutonomyOverride || undefined,
    });
  }

  const selectedModalAgent = selectableAgents.find((a) => a.id === newAgentId);
  const selectedModalProvider = selectedModalAgent
    ? providersByRuntime.get(selectedModalAgent.runtime)
    : undefined;
  const modalAllowedAutonomyOptions = allowedAutonomyStepDownOptions(
    selectedModalAgent?.chat_autonomy_mode,
    selectedModalAgent?.runtime,
  );

  // Scope-aware product resolution so repository suggestions populate for Product, Project, and Ticket scopes.
  const selectedModalProductId =
    newScopeKind === "product"
      ? newProductId
      : newScopeKind === "project"
        ? (projects.find((p) => p.id === newProjectId)?.product_id ??
          newProductId)
        : newScopeKind === "ticket"
          ? (tickets.find((t) => t.id === newTicketId)?.product_id ??
            newProductId)
          : "";
  const selectedModalProduct = products.find(
    (p) => p.product_id === selectedModalProductId,
  );

  return {
    newChatOpen,
    newAgentId,
    setNewAgentId,
    newScopeKind,
    setNewScopeKind,
    newProductId,
    setNewProductId,
    newProjectId,
    setNewProjectId,
    newTicketId,
    setNewTicketId,
    newTitle,
    setNewTitle,
    newPinned,
    setNewPinned,
    newAttachWorktree,
    setNewAttachWorktree,
    newRepo,
    setNewRepo,
    newBaseRef,
    setNewBaseRef,
    newAutonomyOverride,
    setNewAutonomyOverride,
    newChatError,
    isCreating: createSessionMutation.isPending,
    newChatTriggerRef,
    modalAgentSelectRef,
    selectedModalAgent,
    selectedModalProvider,
    modalAllowedAutonomyOptions,
    selectedModalProduct,
    openNewChatModal,
    closeNewChatModal,
    dismissNewChatModal,
    handleCreateChatSubmit,
  };
}

export type NewChatModalState = ReturnType<typeof useNewChatModal>;
