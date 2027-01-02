import { useCallback, useEffect, useRef, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { ApiError } from "../../api/client";
import { useWorkspaceApi } from "../../api/workspace";
import { formatAgentAuthStatusLabel } from "../../lib/agentAuth";
import { agentModelsPrefixKey } from "../../lib/agentModelsQuery";
import type { OwnerAgentDetail, ProviderAuthSessionSnapshot } from "../../types";
import { isAuthSessionActive } from "./harnessAuth";

export function useHarnessAuth(agent: OwnerAgentDetail) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();

  const authQuery = useQuery({
    queryKey: ["agent-auth", agent.id, agent.runtime, agent.host_id ?? "host_local"],
    queryFn: ({ signal }) => api.getAgentAuth(agent.id, undefined, signal),
    staleTime: 10_000,
    retry: false,
  });

  const authItem = authQuery.data;

  const [advancedOpen, setAdvancedOpen] = useState(false);
  const [modeDraft, setModeDraft] = useState("");
  const [binaryDraft, setBinaryDraft] = useState("");
  const [binaryTouched, setBinaryTouched] = useState(false);
  const [wsUrlDraft, setWsUrlDraft] = useState("");
  const [apiBaseDraft, setApiBaseDraft] = useState("https://api.cursor.com");
  const [secretDraft, setSecretDraft] = useState("");
  const [feedback, setFeedback] = useState<{
    kind: "success" | "error";
    text: string;
  } | null>(null);

  // Browser OAuth modal state
  const [modalOpen, setModalOpen] = useState(false);
  const [authSession, setAuthSession] =
    useState<ProviderAuthSessionSnapshot | null>(null);
  const [authStartPending, setAuthStartPending] = useState(false);
  const [authStartError, setAuthStartError] = useState<string | null>(null);
  const startRequestSeqRef = useRef(0);
  const cancelledBeforeStartRef = useRef(false);

  // Cancel any in-flight startAgentAuth request and reset transient modal/form state
  // whenever the card unmounts or switches to a different agent/runtime/host.
  useEffect(() => {
    setModalOpen(false);
    setAuthSession(null);
    setAuthStartPending(false);
    setAuthStartError(null);
    setFeedback(null);
    setSecretDraft("");
    setAdvancedOpen(false);
    setBinaryTouched(false);
    return () => {
      startRequestSeqRef.current += 1;
      cancelledBeforeStartRef.current = true;
    };
  }, [agent.id, agent.runtime, agent.host_id]);

  useEffect(() => {
    if (!authItem) return;
    setModeDraft(authItem.mode);
    setBinaryDraft(authItem.binary_path ?? "");
    setBinaryTouched(false);
    setWsUrlDraft(authItem.ws_url ?? "");
    setApiBaseDraft(authItem.api_base_url ?? "https://api.cursor.com");
  }, [
    authItem?.mode,
    authItem?.binary_path,
    authItem?.ws_url,
    authItem?.api_base_url,
  ]);

  const refreshAll = useCallback(() => {
    void queryClient.invalidateQueries({ queryKey: ["agent-auth", agent.id] });
    void queryClient.invalidateQueries({
      queryKey: agentModelsPrefixKey(agent.id),
    });
    void queryClient.invalidateQueries({ queryKey: ["agents-teams"] });
  }, [agent.id, queryClient]);

  const updateMutation = useMutation({
    mutationFn: () => {
      if (!authItem) return Promise.reject(new Error("Auth state not loaded"));
      const trimmedSecret = secretDraft.trim();
      const trimmedBinary = binaryDraft.trim();
      const trimmedWs = wsUrlDraft.trim();
      const trimmedApiBase = apiBaseDraft.trim();
      const supportsSecretMode =
        (authItem.runtime_kind === "codex" && modeDraft === "external_ws") ||
        (authItem.runtime_kind === "cursor_cloud" && modeDraft === "cloud_api");
      const usesLocalBinary =
        (authItem.runtime_kind === "codex" && modeDraft === "managed_local") ||
        authItem.runtime_kind === "antigravity" ||
        (authItem.runtime_kind === "cursor_cloud" && modeDraft === "local_acp");

      return api.updateAgentAuth(agent.id, {
        mode: modeDraft || undefined,
        binary_path:
          usesLocalBinary && binaryTouched
            ? trimmedBinary || undefined
            : undefined,
        clear_binary_path:
          usesLocalBinary && binaryTouched && !trimmedBinary,
        ws_url:
          authItem.runtime_kind === "codex" && modeDraft === "external_ws"
            ? trimmedWs || undefined
            : undefined,
        clear_ws_url:
          authItem.runtime_kind === "codex" &&
          modeDraft === "external_ws" &&
          !trimmedWs,
        api_base_url:
          authItem.runtime_kind === "cursor_cloud" && modeDraft === "cloud_api"
            ? trimmedApiBase || undefined
            : undefined,
        clear_api_base_url:
          authItem.runtime_kind === "cursor_cloud" &&
          modeDraft === "cloud_api" &&
          !trimmedApiBase,
        secret:
          supportsSecretMode && trimmedSecret ? trimmedSecret : undefined,
      });
    },
    onSuccess: () => {
      setSecretDraft("");
      setBinaryTouched(false);
      setFeedback({
        kind: "success",
        text: "Saved harness authentication overrides.",
      });
      refreshAll();
    },
    onError: (err) => {
      setFeedback({
        kind: "error",
        text:
          err instanceof ApiError
            ? err.message
            : "Failed to save harness overrides.",
      });
    },
  });

  const testMutation = useMutation({
    mutationFn: () => api.testAgentAuth(agent.id),
    onSuccess: (updated) => {
      if (updated.status === "connected") {
        setFeedback({
          kind: "success",
          text: `${updated.display_name} authenticated on ${updated.host_name}.`,
        });
      } else if (updated.last_error) {
        setFeedback({ kind: "error", text: updated.last_error });
      } else {
        setFeedback({
          kind: "error",
          text: `${updated.display_name} status: ${formatAgentAuthStatusLabel(updated.status)}.`,
        });
      }
      refreshAll();
    },
    onError: (err) => {
      setFeedback({
        kind: "error",
        text:
          err instanceof ApiError
            ? err.message
            : "Unable to test harness connection.",
      });
    },
  });

  const signOutMutation = useMutation({
    mutationFn: () => api.signOutAgentAuth(agent.id),
    onSuccess: (updated) => {
      setSecretDraft("");
      if (updated.last_error) {
        setFeedback({ kind: "error", text: updated.last_error });
      } else {
        setFeedback({
          kind: "success",
          text: `Signed out of ${updated.display_name} on ${updated.host_name}.`,
        });
      }
      refreshAll();
    },
    onError: (err) => {
      setFeedback({
        kind: "error",
        text:
          err instanceof ApiError
            ? err.message
            : "Unable to sign out of harness.",
      });
    },
  });

  const handleStartSignIn = useCallback(() => {
    if (!authItem) return;
    startRequestSeqRef.current += 1;
    const reqId = startRequestSeqRef.current;
    cancelledBeforeStartRef.current = false;

    setModalOpen(true);
    setAuthStartError(null);
    setFeedback(null);

    if (authItem.active_auth_session) {
      setAuthSession(authItem.active_auth_session);
      setAuthStartPending(false);
      return;
    }

    setAuthSession(null);
    setAuthStartPending(true);

    void api
      .startAgentAuth(agent.id)
      .then((snap) => {
        if (
          startRequestSeqRef.current !== reqId ||
          cancelledBeforeStartRef.current
        ) {
          if (isAuthSessionActive(snap)) {
            void api
              .cancelAgentAuth(agent.id, { sessionId: snap.session_id })
              .catch(() => {});
          }
          return;
        }
        setAuthStartPending(false);
        setAuthSession(snap);
        if (snap.status === "completed") {
          refreshAll();
        }
      })
      .catch((err) => {
        if (
          startRequestSeqRef.current !== reqId ||
          cancelledBeforeStartRef.current
        ) {
          return;
        }
        setAuthStartPending(false);
        setAuthStartError(
          err instanceof ApiError
            ? err.message
            : `Failed to start ${authItem.display_name} browser sign-in.`,
        );
      });
  }, [agent.id, api, authItem, refreshAll]);

  const handleCloseModal = useCallback(() => {
    if (authStartPending) {
      cancelledBeforeStartRef.current = true;
    }
    setModalOpen(false);
    setAuthSession(null);
    setAuthStartPending(false);
    setAuthStartError(null);
    refreshAll();
  }, [authStartPending, refreshAll]);

  return {
    authQuery,
    authItem,
    advancedOpen,
    setAdvancedOpen,
    modeDraft,
    setModeDraft,
    binaryDraft,
    setBinaryDraft,
    setBinaryTouched,
    wsUrlDraft,
    setWsUrlDraft,
    apiBaseDraft,
    setApiBaseDraft,
    secretDraft,
    setSecretDraft,
    feedback,
    setFeedback,
    updateMutation,
    testMutation,
    signOutMutation,
    modalOpen,
    authSession,
    setAuthSession,
    authStartPending,
    authStartError,
    handleStartSignIn,
    handleCloseModal,
    refreshAll,
  };
}

export type HarnessAuthState = ReturnType<typeof useHarnessAuth>;
