import {
  useCallback,
  useEffect,
  useRef,
  useState,
  type FormEvent,
  type MutableRefObject,
  type RefObject,
} from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import type { ChatStreamState } from "../../../api/client";
import { useWorkspaceApi } from "../../../api/workspace";
import {
  computeSnoozeUntilIso,
  defaultCustomSnoozeInputValue,
  mergeSessionSummary,
  parseCustomSnoozeIso,
  type SnoozePreset,
} from "../../../lib/chatRuntime";
import { reportError, type ReportedError } from "../../../lib/errorFormatting";
import type { SessionEventClearWatermark } from "../../../lib/globalChatStream";
import { patchQueriesData } from "../../../lib/queryRefresher";
import type {
  AgentChatSessionDetailResponse,
  AgentChatSessionSummary,
  ChatSessionListResponse,
} from "../../../types";
import {
  updateActionKind,
  type ChatActionError,
  type ChatActionKind,
  type LocalApprovalOverride,
  type SessionTurnTarget,
  type TurnActionVariables,
  type UpdateSessionVariables,
} from "./chatPanelModel";

export interface UseChatPanelSessionActionsOptions {
  activeSession: AgentChatSessionSummary | null;
  activeSessionId: string | null;
  orgId?: string;
  isScopeArchived: boolean;
  isMountedRef: RefObject<boolean>;
  interactionEpochRef: MutableRefObject<number>;
  activeSessionIdRef: RefObject<string | null>;
  streamStateRef: RefObject<ChatStreamState>;
  clearSessionEvent: (
    sessionId: string,
    watermark?: SessionEventClearWatermark,
  ) => void;
  setHasInteractedWithSession: (interacted: boolean) => void;
  setActionError: (
    error:
      | ChatActionError
      | null
      | ((prev: ChatActionError | null) => ChatActionError | null),
  ) => void;
  clearActionError: (kind: ChatActionKind) => void;
}

export function useChatPanelSessionActions({
  activeSession,
  activeSessionId,
  orgId,
  isScopeArchived,
  isMountedRef,
  interactionEpochRef,
  activeSessionIdRef,
  streamStateRef,
  clearSessionEvent,
  setHasInteractedWithSession,
  setActionError,
  clearActionError,
}: UseChatPanelSessionActionsOptions) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();

  // Inline rename & snooze popover state
  const [renaming, setRenaming] = useState(false);
  const [renameDraft, setRenameDraft] = useState("");
  const [snoozeMenuOpen, setSnoozeMenuOpen] = useState(false);
  const [customSnoozeDraft, setCustomSnoozeDraft] = useState(() =>
    defaultCustomSnoozeInputValue(),
  );
  const [customSnoozeError, setCustomSnoozeError] = useState<string | null>(
    null,
  );
  const renameInputRef = useRef<HTMLInputElement | null>(null);
  const snoozeWrapRef = useRef<HTMLDivElement | null>(null);

  // Inline approval optimistic overlays & concurrent in-flight tracking
  const [localApprovalOverrides, setLocalApprovalOverrides] = useState<
    Record<string, LocalApprovalOverride>
  >({});
  const [resolvingCardIds, setResolvingCardIds] = useState<Set<string>>(
    () => new Set(),
  );
  const resolvingCardIdsRef = useRef<Set<string>>(new Set());
  const [approvalErrors, setApprovalErrors] = useState<
    Record<string, ReportedError>
  >({});

  // Session-scoped checkpoint diff & rollback state (prevents cross-session bleed)
  const [diffTarget, setDiffTarget] = useState<SessionTurnTarget | null>(null);
  const [rollbackConfirmTarget, setRollbackConfirmTarget] =
    useState<SessionTurnTarget | null>(null);
  const [rollbackNotice, setRollbackNotice] = useState<string | null>(null);

  // Dismiss Snooze popover on outside pointerdown.
  useEffect(() => {
    if (!snoozeMenuOpen) return;
    function onPointerDown(event: PointerEvent) {
      if (
        snoozeWrapRef.current &&
        !snoozeWrapRef.current.contains(event.target as Node)
      ) {
        setSnoozeMenuOpen(false);
        setCustomSnoozeError(null);
      }
    }
    document.addEventListener("pointerdown", onPointerDown);
    return () => document.removeEventListener("pointerdown", onPointerDown);
  }, [snoozeMenuOpen]);

  const activeDiffTurnId =
    diffTarget && diffTarget.sessionId === activeSessionId
      ? diffTarget.turnId
      : null;
  const activeRollbackConfirmTurnId =
    rollbackConfirmTarget && rollbackConfirmTarget.sessionId === activeSessionId
      ? rollbackConfirmTarget.turnId
      : null;

  const diffQuery = useQuery({
    queryKey: [
      "chat-turn-diff",
      activeSessionId,
      activeDiffTurnId,
      orgId ?? null,
    ] as const,
    queryFn: ({ signal }) =>
      api.getChatTurnDiff(activeSessionId!, activeDiffTurnId!, orgId, signal),
    enabled: Boolean(activeSessionId && activeDiffTurnId),
    staleTime: 30_000,
    retry: false,
  });

  function retryUpdate(variables: UpdateSessionVariables): void {
    updateSessionMutation.mutate({
      ...variables,
      epoch: interactionEpochRef.current,
    });
  }

  const updateSessionMutation = useMutation({
    onMutate: (variables: UpdateSessionVariables) =>
      clearActionError(updateActionKind(variables)),
    mutationFn: (payload: UpdateSessionVariables) =>
      api.updateChatSession(
        payload.sessionId,
        {
          title: payload.title,
          pinned: payload.pinned,
          status: payload.status,
          snoozed_until: payload.snoozed_until,
          clear_snoozed_until: payload.clear_snoozed_until,
          needs_attention: payload.needs_attention,
        },
        { orgId: payload.requestOrgId ?? undefined },
      ),
    onSuccess: (updated, variables) => {
      clearSessionEvent(updated.id, {
        latestEventSeq: updated.latest_event_seq ?? 0,
        lastReadSeq: updated.last_read_seq ?? 0,
        updatedAt: updated.updated_at,
      });
      patchQueriesData<AgentChatSessionDetailResponse>(
        queryClient,
        {
          queryKey: [
            "chat-session-detail",
            updated.id,
            variables.requestOrgId,
          ],
        },
        (prev) =>
          prev
            ? {
                ...prev,
                session: mergeSessionSummary(prev.session, updated),
              }
            : prev,
      );
      patchQueriesData<ChatSessionListResponse>(
        queryClient,
        { queryKey: ["chat-sessions"] },
        (prev) =>
          prev
            ? {
                ...prev,
                sessions: prev.sessions.map((s) =>
                  s.id === updated.id ? mergeSessionSummary(s, updated) : s,
                ),
              }
            : prev,
      );
      void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
      if (
        !isMountedRef.current ||
        interactionEpochRef.current !== variables.epoch ||
        activeSessionIdRef.current !== variables.sessionId
      ) {
        return;
      }
      setSnoozeMenuOpen(false);
      setCustomSnoozeError(null);
      if (variables.title !== undefined) {
        setRenaming(false);
        setRenameDraft("");
      }
    },
    onError: (err, variables) => {
      if (
        !isMountedRef.current ||
        interactionEpochRef.current !== variables.epoch ||
        activeSessionIdRef.current !== variables.sessionId
      ) {
        return;
      }
      setActionError({
        ...reportError(err, "Failed to update chat session."),
        kind: updateActionKind(variables),
        retry: () => retryUpdate(variables),
      });
    },
  });

  const rollbackMutation = useMutation({
    onMutate: () => clearActionError("rollback"),
    mutationFn: (payload: TurnActionVariables) =>
      api.rollbackChatCheckpoint(payload.sessionId, payload.turnId, {
        orgId: payload.requestOrgId ?? undefined,
      }),
    onSuccess: (res, variables) => {
      if (
        isMountedRef.current &&
        activeSessionIdRef.current === variables.sessionId
      ) {
        setRollbackConfirmTarget(null);
        setDiffTarget(null);
        setRollbackNotice(
          `Restored checkpoint ${res.checkpoint_ref} (${res.restored_commit_sha.slice(0, 8)}).`,
        );
      }
      void queryClient.invalidateQueries({
        queryKey: [
          "chat-session-detail",
          variables.sessionId,
          variables.requestOrgId,
        ],
      });
      void queryClient.invalidateQueries({
        queryKey: ["chat-turns", variables.sessionId, variables.requestOrgId],
      });
      if (
        activeSessionIdRef.current !== variables.sessionId ||
        streamStateRef.current !== "open"
      ) {
        void queryClient.invalidateQueries({
          queryKey: ["chat-events", variables.sessionId, variables.requestOrgId],
        });
      }
      void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
    },
    onError: (err, variables) => {
      if (
        !isMountedRef.current ||
        activeSessionIdRef.current !== variables.sessionId
      ) {
        return;
      }
      setActionError({
        ...reportError(err, "Failed to roll back checkpoint."),
        kind: "rollback",
        turnId: variables.turnId,
      });
    },
  });

  // Scope mutation pending indicators strictly to the active session.
  const isUpdatePendingForActive = Boolean(
    updateSessionMutation.isPending &&
      updateSessionMutation.variables?.sessionId === activeSession?.id,
  );
  const isRollbackPendingForActive = Boolean(
    rollbackMutation.isPending &&
      rollbackMutation.variables?.sessionId === activeSession?.id,
  );

  function startRename() {
    if (!activeSession) return;
    if (renaming) {
      // Keep what was typed so far.
      renameInputRef.current?.focus();
      return;
    }
    setRenameDraft(activeSession.title);
    setRenaming(true);
  }

  function cancelRename() {
    setRenaming(false);
    setRenameDraft("");
    clearActionError("rename");
  }

  function handleRenameSubmit(event: FormEvent) {
    event.preventDefault();
    if (!activeSession || isScopeArchived || isUpdatePendingForActive) {
      return;
    }
    const trimmed = renameDraft.trim();
    if (!trimmed) {
      setActionError({
        ...reportError(null, "Chat title cannot be empty."),
        kind: "rename",
      });
      return;
    }
    updateSessionMutation.mutate({
      epoch: interactionEpochRef.current,
      requestOrgId: orgId ?? null,
      sessionId: activeSession.id,
      title: trimmed,
    });
  }

  function togglePin() {
    if (!activeSession) return;
    updateSessionMutation.mutate({
      epoch: interactionEpochRef.current,
      requestOrgId: orgId ?? null,
      sessionId: activeSession.id,
      pinned: !activeSession.pinned,
    });
  }

  function toggleArchive() {
    if (!activeSession) return;
    updateSessionMutation.mutate({
      epoch: interactionEpochRef.current,
      requestOrgId: orgId ?? null,
      sessionId: activeSession.id,
      status: activeSession.status === "archived" ? "active" : "archived",
    });
  }

  function toggleSnoozeMenu() {
    setCustomSnoozeError(null);
    setCustomSnoozeDraft(defaultCustomSnoozeInputValue());
    setSnoozeMenuOpen((open) => !open);
  }

  function closeSnoozeMenu() {
    setSnoozeMenuOpen(false);
    setCustomSnoozeError(null);
  }

  function applySnooze(preset: SnoozePreset) {
    if (!activeSession) return;
    setCustomSnoozeError(null);
    updateSessionMutation.mutate({
      epoch: interactionEpochRef.current,
      requestOrgId: orgId ?? null,
      sessionId: activeSession.id,
      snoozed_until: computeSnoozeUntilIso(preset),
    });
  }

  function applyCustomSnooze(event: FormEvent) {
    event.preventDefault();
    if (!activeSession) return;
    const parsed = parseCustomSnoozeIso(customSnoozeDraft);
    if (!parsed.ok) {
      setCustomSnoozeError(parsed.error);
      return;
    }
    setCustomSnoozeError(null);
    updateSessionMutation.mutate({
      epoch: interactionEpochRef.current,
      requestOrgId: orgId ?? null,
      sessionId: activeSession.id,
      snoozed_until: parsed.iso,
    });
  }

  function clearSnooze() {
    if (!activeSession) return;
    setCustomSnoozeError(null);
    updateSessionMutation.mutate({
      epoch: interactionEpochRef.current,
      requestOrgId: orgId ?? null,
      sessionId: activeSession.id,
      clear_snoozed_until: true,
    });
  }

  function toggleDiffTarget(turnId: string) {
    if (!activeSession) return;
    setDiffTarget((curr) =>
      curr?.sessionId === activeSession.id && curr.turnId === turnId
        ? null
        : {
            sessionId: activeSession.id,
            turnId,
          },
    );
  }

  function openRollbackConfirm(turnId: string) {
    if (!activeSession) return;
    setRollbackConfirmTarget({
      sessionId: activeSession.id,
      turnId,
    });
  }

  function confirmRollback() {
    if (!activeSession || !activeRollbackConfirmTurnId) return;
    setHasInteractedWithSession(true);
    rollbackMutation.mutate({
      requestOrgId: orgId ?? null,
      sessionId: activeSession.id,
      turnId: activeRollbackConfirmTurnId,
    });
  }

  async function handleResolveApproval(
    decisionCardId: string,
    approve: boolean,
    note?: string,
  ) {
    const targetSessionId = activeSessionIdRef.current;
    if (!targetSessionId || resolvingCardIdsRef.current.has(decisionCardId)) {
      return;
    }
    resolvingCardIdsRef.current.add(decisionCardId);
    setHasInteractedWithSession(true);
    setResolvingCardIds(new Set(resolvingCardIdsRef.current));
    setApprovalErrors((prev) => {
      const next = { ...prev };
      delete next[decisionCardId];
      return next;
    });
    try {
      await api.resolveChatApproval(
        targetSessionId,
        decisionCardId,
        {
          approve,
          note: approve ? undefined : note?.trim() || "Rejected from chat",
          org_id: orgId,
        },
        { orgId },
      );
      if (
        isMountedRef.current &&
        activeSessionIdRef.current === targetSessionId
      ) {
        setLocalApprovalOverrides((prev) => ({
          ...prev,
          [decisionCardId]: {
            status: approve ? "approved" : "rejected",
            reason: approve ? undefined : note?.trim() || "Rejected from chat",
          },
        }));
      }
      void queryClient.invalidateQueries({ queryKey: ["inbox"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
      void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
      void queryClient.invalidateQueries({
        queryKey: ["chat-session-detail", targetSessionId, orgId ?? null],
      });
      if (
        activeSessionIdRef.current !== targetSessionId ||
        streamStateRef.current !== "open"
      ) {
        void queryClient.invalidateQueries({
          queryKey: ["chat-events", targetSessionId, orgId ?? null],
        });
      }
      void queryClient.invalidateQueries({
        queryKey: ["chat-turns", targetSessionId, orgId ?? null],
      });
    } catch (err) {
      if (
        isMountedRef.current &&
        activeSessionIdRef.current === targetSessionId
      ) {
        setApprovalErrors((prev) => ({
          ...prev,
          [decisionCardId]: reportError(
            err,
            "Failed to resolve approval decision.",
          ),
        }));
      }
    } finally {
      resolvingCardIdsRef.current.delete(decisionCardId);
      if (isMountedRef.current) {
        setResolvingCardIds(new Set(resolvingCardIdsRef.current));
      }
    }
  }

  function dismissApprovalError(cardId: string) {
    setApprovalErrors(({ [cardId]: _dismissed, ...rest }) => rest);
  }

  const resetSessionActionState = useCallback(
    ({ keepStream = false } = {}) => {
      if (!keepStream) {
        setLocalApprovalOverrides({});
        setApprovalErrors({});
      }
      setRenaming(false);
      setRenameDraft("");
      setSnoozeMenuOpen(false);
      setCustomSnoozeError(null);
      setDiffTarget(null);
      setRollbackConfirmTarget(null);
      setRollbackNotice(null);
    },
    [],
  );

  return {
    renaming,
    setRenaming,
    renameDraft,
    setRenameDraft,
    renameInputRef,
    startRename,
    cancelRename,
    handleRenameSubmit,
    snoozeMenuOpen,
    customSnoozeDraft,
    setCustomSnoozeDraft,
    customSnoozeError,
    setCustomSnoozeError,
    snoozeWrapRef,
    toggleSnoozeMenu,
    closeSnoozeMenu,
    applySnooze,
    applyCustomSnooze,
    clearSnooze,
    togglePin,
    toggleArchive,
    isUpdatePendingForActive,
    activeDiffTurnId,
    diffQuery,
    toggleDiffTarget,
    closeDiff: () => setDiffTarget(null),
    activeRollbackConfirmTurnId,
    rollbackNotice,
    dismissRollbackNotice: () => setRollbackNotice(null),
    openRollbackConfirm,
    cancelRollbackConfirm: () => setRollbackConfirmTarget(null),
    confirmRollback,
    isRollbackPendingForActive,
    localApprovalOverrides,
    resolvingCardIds,
    approvalErrors,
    handleResolveApproval,
    dismissApprovalError,
    resetSessionActionState,
  };
}
