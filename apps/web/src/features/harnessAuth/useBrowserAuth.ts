import {
  useCallback,
  useEffect,
  useRef,
  useState,
  type FormEvent,
} from "react";
import { useMutation } from "@tanstack/react-query";
import { ApiError } from "../../api/client";
import { useWorkspaceApi } from "../../api/workspace";
import { isSafeHttpsUrl } from "../../lib/agentAuth";
import type {
  AgentHarnessAuthItem,
  OwnerAgentDetail,
  ProviderAuthSessionSnapshot,
} from "../../types";
import { isAuthSessionActive } from "./harnessAuth";

export interface AgentBrowserAuthModalProps {
  agent: OwnerAgentDetail;
  authItem: AgentHarnessAuthItem;
  session: ProviderAuthSessionSnapshot | null;
  isStarting: boolean;
  startError: string | null;
  onSessionUpdate: (snap: ProviderAuthSessionSnapshot) => void;
  onCancelOrClose: () => void;
  onCompleted: () => void;
}

export function useBrowserAuth({
  agent,
  authItem,
  session,
  isStarting,
  onSessionUpdate,
  onCancelOrClose,
  onCompleted,
}: AgentBrowserAuthModalProps) {
  const api = useWorkspaceApi();
  const [codeInput, setCodeInput] = useState("");
  const [codeSubmitted, setCodeSubmitted] = useState(false);
  const [submitError, setSubmitError] = useState<string | null>(null);
  const [copiedUrl, setCopiedUrl] = useState(false);
  const [copiedCode, setCopiedCode] = useState(false);
  const [copyError, setCopyError] = useState<string | null>(null);

  useEffect(() => {
    setCodeSubmitted(false);
    setCodeInput("");
    setSubmitError(null);
  }, [session?.session_id]);

  useEffect(() => {
    if (session?.status === "failed") {
      setCodeSubmitted(false);
    }
  }, [session?.status]);

  const sessionRef = useRef(session);
  sessionRef.current = session;
  const onCompletedRef = useRef(onCompleted);
  onCompletedRef.current = onCompleted;
  const onSessionUpdateRef = useRef(onSessionUpdate);
  onSessionUpdateRef.current = onSessionUpdate;
  const onCancelOrCloseRef = useRef(onCancelOrClose);
  onCancelOrCloseRef.current = onCancelOrClose;

  const urlCopyTimerRef = useRef<number | null>(null);
  const codeCopyTimerRef = useRef<number | null>(null);

  useEffect(() => {
    return () => {
      if (urlCopyTimerRef.current !== null) {
        window.clearTimeout(urlCopyTimerRef.current);
      }
      if (codeCopyTimerRef.current !== null) {
        window.clearTimeout(codeCopyTimerRef.current);
      }
    };
  }, []);

  const submitCodeMutation = useMutation({
    mutationFn: (code: string) => api.submitAgentAuthCode(agent.id, { code }),
    onSuccess: (snap) => {
      setCodeInput("");
      setSubmitError(null);
      setCodeSubmitted(snap.status !== "failed");
      onSessionUpdateRef.current(snap);
      if (snap.status === "completed") {
        onCompletedRef.current();
      }
    },
    onError: (err) => {
      setCodeSubmitted(false);
      setSubmitError(
        err instanceof ApiError
          ? err.message
          : "Unable to submit authorization code.",
      );
    },
  });

  const cancelInFlightRef = useRef(false);

  const cancelMutation = useMutation({
    mutationFn: () =>
      api.cancelAgentAuth(agent.id, {
        sessionId: sessionRef.current?.session_id,
      }),
    onSettled: () => {
      cancelInFlightRef.current = false;
      onCancelOrCloseRef.current();
    },
  });

  const active = isStarting || isAuthSessionActive(session);
  const cancelPending = cancelMutation.isPending;
  const triggerCancel = cancelMutation.mutate;

  const handleCloseAction = useCallback(() => {
    if (cancelPending || cancelInFlightRef.current) return;
    if (isStarting) {
      onCancelOrCloseRef.current();
    } else if (isAuthSessionActive(session)) {
      cancelInFlightRef.current = true;
      triggerCancel();
    } else {
      onCancelOrCloseRef.current();
    }
  }, [cancelPending, triggerCancel, isStarting, session]);

  useEffect(() => {
    if (!isAuthSessionActive(session)) return;
    let disposed = false;
    let timerId: number | null = null;
    let activeController: AbortController | null = null;

    const scheduleNext = () => {
      if (disposed) return;
      timerId = window.setTimeout(() => {
        if (disposed) return;
        const controller = new AbortController();
        activeController = controller;
        void api
          .getAgentAuthStatus(agent.id, undefined, controller.signal)
          .then((res) => {
            if (disposed || controller.signal.aborted) return;
            if (res.status === "host_offline") {
              const prev = sessionRef.current;
              if (prev) {
                onSessionUpdateRef.current({
                  ...prev,
                  status: "failed",
                  error: `Host ${authItem.host_name} went offline during sign-in.`,
                  updated_at: new Date().toISOString(),
                });
              }
              return;
            }
            if (!res.session) {
              const prev = sessionRef.current;
              if (prev) {
                onSessionUpdateRef.current({
                  ...prev,
                  status: res.status === "connected" ? "completed" : "failed",
                  error:
                    res.status === "connected"
                      ? undefined
                      : "Sign-in session expired or host restarted. Please retry.",
                  updated_at: new Date().toISOString(),
                });
                if (res.status === "connected") {
                  onCompletedRef.current();
                }
              }
              return;
            }
            onSessionUpdateRef.current(res.session);
            if (res.session.status === "completed") {
              onCompletedRef.current();
              return;
            }
            if (!isAuthSessionActive(res.session)) {
              return;
            }
            scheduleNext();
          })
          .catch(() => {
            if (!disposed && !controller.signal.aborted) {
              scheduleNext();
            }
          });
      }, 1500);
    };

    scheduleNext();
    return () => {
      disposed = true;
      if (timerId !== null) {
        window.clearTimeout(timerId);
      }
      activeController?.abort();
    };
  }, [
    api,
    agent.id,
    authItem.host_name,
    session?.session_id,
    session?.status,
  ]);

  async function copyText(text: string, target: "url" | "code") {
    setCopyError(null);
    try {
      await navigator.clipboard.writeText(text);
      if (target === "url") {
        setCopiedUrl(true);
        if (urlCopyTimerRef.current !== null) {
          window.clearTimeout(urlCopyTimerRef.current);
        }
        urlCopyTimerRef.current = window.setTimeout(
          () => setCopiedUrl(false),
          1800,
        );
      } else {
        setCopiedCode(true);
        if (codeCopyTimerRef.current !== null) {
          window.clearTimeout(codeCopyTimerRef.current);
        }
        codeCopyTimerRef.current = window.setTimeout(
          () => setCopiedCode(false),
          1800,
        );
      }
    } catch {
      setCopyError(
        target === "url"
          ? "Clipboard access unavailable — right-click Open in Browser to copy the link."
          : "Clipboard access unavailable — copy the value manually.",
      );
    }
  }

  function handleSubmitCode(event: FormEvent) {
    event.preventDefault();
    const trimmed = codeInput.trim();
    if (!trimmed) {
      setSubmitError("Paste the authorization code returned by the browser.");
      return;
    }
    setSubmitError(null);
    submitCodeMutation.mutate(trimmed);
  }

  const safeAuthUrl =
    session?.auth_url && isSafeHttpsUrl(session.auth_url)
      ? session.auth_url
      : null;
  const unsafeAuthUrlPresent = Boolean(session?.auth_url) && !safeAuthUrl;
  const verifyingCode =
    Boolean(session?.needs_code_input) &&
    (submitCodeMutation.isPending ||
      codeSubmitted ||
      session?.status === "awaiting_browser");

  return {
    active,
    cancelMutation,
    handleCloseAction,
    safeAuthUrl,
    unsafeAuthUrlPresent,
    copyText,
    copiedUrl,
    copiedCode,
    copyError,
    verifyingCode,
    handleSubmitCode,
    codeInput,
    setCodeInput,
    submitError,
    submitCodeMutation,
  };
}
