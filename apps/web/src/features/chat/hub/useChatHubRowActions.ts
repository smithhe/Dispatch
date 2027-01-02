import { useCallback, useEffect, useRef, useState, type FormEvent } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { ApiError } from "../../../api/client";
import { useWorkspaceApi } from "../../../api/workspace";
import {
  defaultCustomSnoozeInputValue,
  mergeSessionSummary,
  parseCustomSnoozeIso,
} from "../../../lib/chatRuntime";
import type { SessionEventClearWatermark } from "../../../lib/globalChatStream";
import { patchQueriesData } from "../../../lib/queryRefresher";
import type {
  AgentChatSessionDetailResponse,
  AgentChatSessionSummary,
  ChatSessionListResponse,
} from "../../../types";
import {
  computePortalMenuPosition,
  type PortalMenuPosition,
} from "./chatHubModel";

export interface UpdateChatSessionPayload {
  sessionId: string;
  title?: string;
  pinned?: boolean;
  status?: "active" | "archived";
  snoozed_until?: string;
  clear_snoozed_until?: boolean;
  needs_attention?: boolean;
}

/**
 * Row action menu, inline rename, custom snooze, and session-update / mark-read
 * mutations for the Chat Hub sidebar. Owned by ChatHubView so in-flight
 * mutations outlive menu close or reopen.
 */
export function useChatHubRowActions({
  clearSessionEvent,
}: {
  clearSessionEvent: (
    sessionId: string,
    watermark?: SessionEventClearWatermark,
  ) => void;
}) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();

  // Quick row actions menu (portaled to document.body) / rename / custom snooze state
  const [openMenuSessionId, setOpenMenuSessionId] = useState<string | null>(
    null,
  );
  const [menuPosition, setMenuPosition] = useState<PortalMenuPosition | null>(
    null,
  );
  const [rowCustomSnoozeDraft, setRowCustomSnoozeDraft] = useState(() =>
    defaultCustomSnoozeInputValue(),
  );
  const [rowCustomSnoozeError, setRowCustomSnoozeError] = useState<
    string | null
  >(null);
  const [renamingSessionId, setRenamingSessionId] = useState<string | null>(
    null,
  );
  const [renameDraft, setRenameDraft] = useState("");
  const [hubActionError, setHubActionError] = useState<string | null>(null);
  const portalMenuRef = useRef<HTMLDivElement | null>(null);
  const menuTriggerElRef = useRef<HTMLButtonElement | null>(null);

  const closeRowMenu = useCallback((restoreFocus = false) => {
    setOpenMenuSessionId(null);
    setMenuPosition(null);
    setRowCustomSnoozeError(null);
    if (restoreFocus) {
      menuTriggerElRef.current?.focus();
    }
  }, []);

  const toggleRowMenu = useCallback(
    (sessionId: string, trigger: HTMLButtonElement) => {
      if (openMenuSessionId === sessionId) {
        closeRowMenu(false);
        return;
      }
      menuTriggerElRef.current = trigger;
      setRowCustomSnoozeError(null);
      setRowCustomSnoozeDraft(defaultCustomSnoozeInputValue());
      setMenuPosition(
        computePortalMenuPosition(trigger.getBoundingClientRect()),
      );
      setOpenMenuSessionId(sessionId);
    },
    [closeRowMenu, openMenuSessionId],
  );

  const startRenamingSession = useCallback(
    (session: AgentChatSessionSummary) => {
      closeRowMenu(false);
      setRenameDraft(session.title);
      setRenamingSessionId(session.id);
    },
    [closeRowMenu],
  );

  const cancelRenamingSession = useCallback(() => {
    setRenamingSessionId(null);
    setRenameDraft("");
  }, []);

  // Dismiss portaled row action menu on outside pointerdown, viewport resize, or external scroll.
  useEffect(() => {
    if (!openMenuSessionId) return;
    function onPointerDown(event: PointerEvent) {
      const target = event.target as Node | null;
      if (
        (portalMenuRef.current && portalMenuRef.current.contains(target)) ||
        (menuTriggerElRef.current && menuTriggerElRef.current.contains(target))
      ) {
        return;
      }
      closeRowMenu(false);
    }
    function onResize() {
      closeRowMenu(false);
    }
    function onScroll(event: Event) {
      const target = event.target;
      if (
        portalMenuRef.current &&
        target instanceof Node &&
        portalMenuRef.current.contains(target)
      ) {
        return;
      }
      if (
        target === window ||
        target === document ||
        (menuTriggerElRef.current &&
          target instanceof Node &&
          target.contains(menuTriggerElRef.current))
      ) {
        closeRowMenu(false);
      }
    }
    document.addEventListener("pointerdown", onPointerDown);
    window.addEventListener("resize", onResize);
    window.addEventListener("scroll", onScroll, true);
    return () => {
      document.removeEventListener("pointerdown", onPointerDown);
      window.removeEventListener("resize", onResize);
      window.removeEventListener("scroll", onScroll, true);
    };
  }, [closeRowMenu, openMenuSessionId]);

  const updateSessionMutation = useMutation({
    mutationFn: (payload: UpdateChatSessionPayload) =>
      api.updateChatSession(payload.sessionId, {
        title: payload.title,
        pinned: payload.pinned,
        status: payload.status,
        snoozed_until: payload.snoozed_until,
        clear_snoozed_until: payload.clear_snoozed_until,
        needs_attention: payload.needs_attention,
      }),
    onSuccess: (updated) => {
      clearSessionEvent(updated.id, {
        latestEventSeq: updated.latest_event_seq ?? 0,
        lastReadSeq: updated.last_read_seq ?? 0,
        updatedAt: updated.updated_at,
      });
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
      patchQueriesData<AgentChatSessionDetailResponse>(
        queryClient,
        { queryKey: ["chat-session-detail", updated.id, null] },
        (prev) =>
          prev
            ? {
                ...prev,
                session: mergeSessionSummary(prev.session, updated),
              }
            : prev,
      );
      closeRowMenu(false);
      setRenamingSessionId(null);
      setRenameDraft("");
      setHubActionError(null);
      void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
    },
    onError: (err) => {
      setHubActionError(
        err instanceof ApiError
          ? err.message
          : "Failed to update chat thread.",
      );
    },
  });

  const markReadMutation = useMutation({
    mutationFn: (payload: { sessionId: string; readSeq?: number }) =>
      api.markChatSessionRead(payload.sessionId, {
        read_seq: payload.readSeq,
      }),
    onSuccess: (res) => {
      clearSessionEvent(res.session.id, {
        latestEventSeq: res.session.latest_event_seq ?? 0,
        lastReadSeq: res.session.last_read_seq ?? 0,
        updatedAt: res.session.updated_at,
      });
      closeRowMenu(false);
      setHubActionError(null);
      patchQueriesData<ChatSessionListResponse>(
        queryClient,
        { queryKey: ["chat-sessions"] },
        (prev) =>
          prev
            ? {
                ...prev,
                sessions: prev.sessions.map((s) =>
                  s.id === res.session.id
                    ? mergeSessionSummary(s, res.session)
                    : s,
                ),
              }
            : prev,
      );
      patchQueriesData<AgentChatSessionDetailResponse>(
        queryClient,
        { queryKey: ["chat-session-detail", res.session.id, null] },
        (prev) =>
          prev
            ? {
                ...prev,
                session: mergeSessionSummary(prev.session, res.session),
              }
            : prev,
      );
      void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
    },
    onError: (err) => {
      setHubActionError(
        err instanceof ApiError ? err.message : "Failed to mark thread read.",
      );
    },
  });

  function handleInlineRenameSubmit(event: FormEvent, sessionId: string) {
    event.preventDefault();
    const trimmed = renameDraft.trim();
    if (!trimmed) {
      setHubActionError("Thread title cannot be empty.");
      return;
    }
    updateSessionMutation.mutate({ sessionId, title: trimmed });
  }

  function handleRowCustomSnoozeSubmit(event: FormEvent, sessionId: string) {
    event.preventDefault();
    const parsed = parseCustomSnoozeIso(rowCustomSnoozeDraft);
    if (!parsed.ok) {
      setRowCustomSnoozeError(parsed.error);
      return;
    }
    setRowCustomSnoozeError(null);
    updateSessionMutation.mutate({
      sessionId,
      snoozed_until: parsed.iso,
    });
  }

  return {
    openMenuSessionId,
    menuPosition,
    portalMenuRef,
    rowCustomSnoozeDraft,
    setRowCustomSnoozeDraft,
    rowCustomSnoozeError,
    setRowCustomSnoozeError,
    renamingSessionId,
    renameDraft,
    setRenameDraft,
    hubActionError,
    isUpdatingSession: updateSessionMutation.isPending,
    closeRowMenu,
    toggleRowMenu,
    startRenamingSession,
    cancelRenamingSession,
    updateSession: updateSessionMutation.mutate,
    markSessionRead: markReadMutation.mutate,
    handleInlineRenameSubmit,
    handleRowCustomSnoozeSubmit,
  };
}

export type ChatHubRowActionsState = ReturnType<typeof useChatHubRowActions>;
