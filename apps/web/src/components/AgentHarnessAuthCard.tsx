import {
  useCallback,
  useEffect,
  useRef,
  useState,
  type FormEvent,
} from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import { formatRelativeTime } from "../lib/format";
import type {
  AgentHarnessAuthItem,
  AgentHarnessAuthStatus,
  OwnerAgentDetail,
  ProviderAuthSessionSnapshot,
  RuntimeKind,
} from "../types";
import { isSafeHttpsUrl } from "./ProviderSetupPanel";

export function formatAgentAuthStatusLabel(
  status: AgentHarnessAuthStatus,
): string {
  switch (status) {
    case "connected":
      return "Connected";
    case "auth_required":
      return "Auth Required";
    case "binary_missing":
      return "CLI Not Found";
    case "host_offline":
      return "Host Offline";
    case "unconfigured":
      return "Not Configured";
    case "error":
      return "Error";
  }
}

export function agentAuthStatusPillClass(
  status: AgentHarnessAuthStatus,
): string {
  switch (status) {
    case "connected":
      return "pill pill-done";
    case "auth_required":
      return "pill pill-blocked";
    case "host_offline":
    case "binary_missing":
    case "error":
      return "pill pill-stopped";
    case "unconfigured":
      return "pill";
  }
}

function formatModeLabel(runtimeKind: RuntimeKind, mode: string): string {
  if (runtimeKind === "codex") {
    return mode === "external_ws"
      ? "External WebSocket"
      : "Managed Local (codex app-server)";
  }
  if (runtimeKind === "cursor_cloud") {
    return mode === "cloud_api"
      ? "Cloud REST API Key"
      : "Local CLI via Browser OAuth (cursor-agent acp)";
  }
  return "Local ACP (agy acp --stdio)";
}

function isAuthSessionActive(
  session: ProviderAuthSessionSnapshot | null | undefined,
): boolean {
  if (!session) return false;
  return (
    session.status === "starting" ||
    session.status === "awaiting_browser" ||
    session.status === "awaiting_code"
  );
}

interface AgentBrowserAuthModalProps {
  agent: OwnerAgentDetail;
  authItem: AgentHarnessAuthItem;
  session: ProviderAuthSessionSnapshot | null;
  isStarting: boolean;
  startError: string | null;
  onSessionUpdate: (snap: ProviderAuthSessionSnapshot) => void;
  onCancelOrClose: () => void;
  onCompleted: () => void;
}

function AgentBrowserAuthModal({
  agent,
  authItem,
  session,
  isStarting,
  startError,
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

  const cancelMutation = useMutation({
    mutationFn: () =>
      api.cancelAgentAuth(agent.id, {
        sessionId: sessionRef.current?.session_id,
      }),
    onSettled: () => {
      onCancelOrCloseRef.current();
    },
  });

  const active = isStarting || isAuthSessionActive(session);
  const cancelPending = cancelMutation.isPending;
  const triggerCancel = cancelMutation.mutate;

  const handleCloseAction = useCallback(() => {
    if (cancelPending) return;
    if (isStarting) {
      onCancelOrCloseRef.current();
    } else if (isAuthSessionActive(session)) {
      triggerCancel();
    } else {
      onCancelOrCloseRef.current();
    }
  }, [cancelPending, triggerCancel, isStarting, session]);

  useEffect(() => {
    function onKeyDown(event: KeyboardEvent) {
      if (event.key === "Escape") {
        event.preventDefault();
        handleCloseAction();
      }
    }
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [handleCloseAction]);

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

  return (
    <div className="modal-backdrop" role="presentation">
      <div
        className="modal-dialog"
        role="dialog"
        aria-modal="true"
        aria-labelledby="agent-auth-modal-title"
      >
        <div className="modal-head">
          <h2 id="agent-auth-modal-title" className="modal-title">
            Sign in to {authItem.display_name} — {agent.name}
          </h2>
          <button
            type="button"
            className="btn btn-sm btn-ghost"
            disabled={cancelMutation.isPending}
            onClick={handleCloseAction}
          >
            Close
          </button>
        </div>

        <div className="modal-body">
          <p className="provider-mode-caption">
            Authenticating on <strong>{authItem.host_name}</strong> inside an
            isolated per-agent home directory. Tokens never leave{" "}
            {authItem.host_name}.
          </p>

          {startError ? (
            <div className="form-error" role="alert">
              {startError}
            </div>
          ) : null}

          {!session && isStarting ? (
            <div className="provider-auth-loading" role="status">
              <span className="provider-auth-spinner" aria-hidden="true" />
              <span>
                Starting official {authItem.display_name} CLI sign-in on{" "}
                {authItem.host_name}...
              </span>
            </div>
          ) : null}

          {session ? (
            <>
              {session.status === "completed" ? (
                <div className="success-banner" role="status">
                  <span>
                    <strong>Connected!</strong> {agent.name} is signed in to{" "}
                    {authItem.display_name} on {authItem.host_name}.
                  </span>
                </div>
              ) : session.status === "failed" ? (
                <div className="form-error" role="alert">
                  {session.error ?? "Sign-in did not complete."}
                </div>
              ) : session.status === "cancelled" ? (
                <p className="view-subtitle">Sign-in session was cancelled.</p>
              ) : (
                <>
                  <p className="view-subtitle">
                    Open the official sign-in link in your browser to authorize{" "}
                    <strong>{authItem.display_name}</strong> for{" "}
                    <strong>{agent.name}</strong>.
                  </p>

                  {safeAuthUrl ? (
                    <div className="provider-auth-url-box">
                      <div className="provider-auth-url-actions">
                        <a
                          href={safeAuthUrl}
                          target="_blank"
                          rel="noopener noreferrer"
                          className="inbox-btn inbox-btn-primary roster-btn-sm"
                        >
                          Open in Browser
                        </a>
                        <button
                          type="button"
                          className="inbox-btn roster-btn-sm"
                          onClick={() => void copyText(safeAuthUrl, "url")}
                        >
                          {copiedUrl ? "Copied!" : "Copy Link"}
                        </button>
                      </div>
                    </div>
                  ) : unsafeAuthUrlPresent ? (
                    <div className="form-error" role="alert">
                      Received an unsupported non-HTTPS sign-in URL and blocked
                      it for security. Cancel and retry sign-in.
                    </div>
                  ) : (
                    <p className="view-subtitle">
                      Waiting for sign-in URL from CLI...
                    </p>
                  )}

                  {session.device_code ? (
                    <div className="provider-device-code-box">
                      <span className="provider-device-code-label">
                        One-time device code
                      </span>
                      <div className="provider-device-code-row">
                        <code className="provider-device-code">
                          {session.device_code}
                        </code>
                        <button
                          type="button"
                          className="inbox-btn roster-btn-sm"
                          onClick={() =>
                            void copyText(session.device_code!, "code")
                          }
                        >
                          {copiedCode ? "Copied!" : "Copy Code"}
                        </button>
                      </div>
                    </div>
                  ) : null}

                  {copyError ? (
                    <div className="form-error" role="alert">
                      {copyError}
                    </div>
                  ) : null}

                  {session.needs_code_input ? (
                    verifyingCode ? (
                      <div
                        className="provider-auth-loading"
                        role="status"
                        aria-live="polite"
                      >
                        <span
                          className="provider-auth-spinner"
                          aria-hidden="true"
                        />
                        <span>Authenticating…</span>
                      </div>
                    ) : (
                      <form
                        className="provider-code-form"
                        onSubmit={handleSubmitCode}
                      >
                        <div className="form-field">
                          <label htmlFor="agent-oauth-code-input">
                            Paste Authorization Code
                          </label>
                          <input
                            id="agent-oauth-code-input"
                            type="password"
                            autoComplete="off"
                            className="field-input inbox-field-control mono-ref"
                            value={codeInput}
                            onChange={(e) => setCodeInput(e.target.value)}
                            placeholder="Paste authorization code from browser..."
                          />
                        </div>
                        {submitError ? (
                          <div className="form-error" role="alert">
                            {submitError}
                          </div>
                        ) : null}
                        <button
                          type="submit"
                          className="inbox-btn inbox-btn-primary roster-btn-sm"
                          disabled={submitCodeMutation.isPending}
                        >
                          Submit Code
                        </button>
                      </form>
                    )
                  ) : (
                    <p className="pref-toggle-hint">
                      Waiting for browser confirmation... this dialog updates
                      automatically once sign-in succeeds.
                    </p>
                  )}
                </>
              )}
            </>
          ) : null}
        </div>

        <div className="modal-footer">
          {active ? (
            <button
              type="button"
              className="inbox-btn"
              disabled={cancelMutation.isPending}
              onClick={handleCloseAction}
            >
              {cancelMutation.isPending ? "Cancelling..." : "Cancel"}
            </button>
          ) : (
            <button
              type="button"
              className="inbox-btn inbox-btn-primary"
              onClick={handleCloseAction}
            >
              Done
            </button>
          )}
        </div>
      </div>
    </div>
  );
}

interface AgentHarnessAuthCardProps {
  agent: OwnerAgentDetail;
  onNavigateHosts?: () => void;
}

export function AgentHarnessAuthCard({
  agent,
  onNavigateHosts,
}: AgentHarnessAuthCardProps) {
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

  if (authQuery.isLoading && !authItem) {
    return (
      <div className="agent-auth-panel">
        <p className="pref-toggle-hint">
          Checking harness authentication status...
        </p>
      </div>
    );
  }

  if (authQuery.isError && !authItem) {
    return (
      <div className="agent-auth-panel">
        <div className="form-error" role="alert">
          Unable to load harness authentication status for this agent.
        </div>
      </div>
    );
  }

  if (!authItem) return null;

  const isBusy =
    updateMutation.isPending ||
    testMutation.isPending ||
    signOutMutation.isPending;
  const hostOffline = authItem.host_status === "offline";
  const showFeedback =
    feedback !== null &&
    !(feedback.kind === "error" && authItem.last_error === feedback.text);

  return (
    <section
      className="agent-auth-panel"
      aria-label={`Single-Harness Authentication for ${agent.name}`}
    >
      <div className="agent-auth-head">
        <div className="provider-card-title-group">
          <strong className="agent-auth-title">
            {authItem.display_name} Authentication
          </strong>
          <span className="provider-mode-caption">
            Authenticating on <strong>{authItem.host_name}</strong> ·{" "}
            {formatModeLabel(authItem.runtime_kind, authItem.mode)}
          </span>
        </div>
        <span className={agentAuthStatusPillClass(authItem.status)}>
          {formatAgentAuthStatusLabel(authItem.status)}
        </span>
      </div>

      <div className="provider-meta-row">
        {authItem.account_hint ? (
          <span className="provider-account-hint" title={authItem.account_hint}>
            {authItem.account_hint}
          </span>
        ) : null}
        {authItem.last_verified_at ? (
          <span className="provider-verified-meta">
            Verified {formatRelativeTime(authItem.last_verified_at)}
          </span>
        ) : null}
        {authItem.has_saved_secret ? (
          <span className="roster-runtime-tag">API credential saved</span>
        ) : null}
      </div>

      {hostOffline ? (
        <div className="provider-readiness-callout" role="status">
          <span>
            <strong>{authItem.host_name}</strong> is currently offline.
            Reconnect <code>dispatch-host</code> on that machine to sign in or
            run turns.
          </span>
          {onNavigateHosts ? (
            <button
              type="button"
              className="roster-inline-link"
              onClick={onNavigateHosts}
            >
              Settings → Hosts
            </button>
          ) : null}
        </div>
      ) : null}

      {!hostOffline && authItem.last_error ? (
        <div className="form-error" role="alert">
          {authItem.last_error}
        </div>
      ) : null}

      {showFeedback && feedback ? (
        <div
          className={
            feedback.kind === "success" ? "success-banner" : "form-error"
          }
          role={feedback.kind === "success" ? "status" : "alert"}
        >
          <span>{feedback.text}</span>
          {feedback.kind === "success" ? (
            <button
              type="button"
              className="inbox-banner-dismiss"
              aria-label="Dismiss message"
              onClick={() => setFeedback(null)}
            >
              ×
            </button>
          ) : null}
        </div>
      ) : null}

      <div className="provider-card-actions">
        {authItem.supports_browser_auth ? (
          <button
            type="button"
            className="inbox-btn inbox-btn-primary roster-btn-sm"
            disabled={isBusy || hostOffline || !authItem.binary_found}
            title={
              hostOffline
                ? `${authItem.host_name} is offline`
                : !authItem.binary_found
                  ? `Install ${authItem.binary_path ?? "CLI"} on ${authItem.host_name} first`
                  : `Sign in to ${authItem.display_name} on ${authItem.host_name}`
            }
            onClick={handleStartSignIn}
          >
            {authItem.status === "connected"
              ? "Re-authenticate"
              : "Sign In with Browser"}
          </button>
        ) : null}

        <button
          type="button"
          className="inbox-btn roster-btn-sm"
          disabled={isBusy || hostOffline}
          onClick={() => {
            setFeedback(null);
            testMutation.mutate();
          }}
        >
          {testMutation.isPending ? "Testing..." : "Test Connection"}
        </button>

        {authItem.status === "connected" || authItem.has_saved_secret ? (
          <button
            type="button"
            className="inbox-btn roster-btn-sm"
            disabled={isBusy || hostOffline}
            onClick={() => {
              setFeedback(null);
              signOutMutation.mutate();
            }}
          >
            {signOutMutation.isPending ? "Signing Out..." : "Sign Out"}
          </button>
        ) : null}
      </div>

      <div className="provider-advanced-block">
        <button
          type="button"
          className="provider-advanced-toggle"
          aria-expanded={advancedOpen}
          onClick={() =>
            setAdvancedOpen((prev) => {
              if (prev) setSecretDraft("");
              return !prev;
            })
          }
        >
          <span>Advanced / API Key</span>
          <span aria-hidden="true">{advancedOpen ? "▾" : "▸"}</span>
        </button>

        {advancedOpen ? (
          <form
            className="provider-advanced-form"
            onSubmit={(e: FormEvent) => {
              e.preventDefault();
              setFeedback(null);
              updateMutation.mutate();
            }}
          >
            {authItem.runtime_kind === "codex" ? (
              <>
                <div className="form-field">
                  <label htmlFor={`agent-auth-mode-${agent.id}`}>
                    Connection Mode
                  </label>
                  <select
                    id={`agent-auth-mode-${agent.id}`}
                    className="field-select inbox-field-control"
                    value={modeDraft}
                    onChange={(e) => {
                      setModeDraft(e.target.value);
                      setSecretDraft("");
                    }}
                  >
                    <option value="managed_local">
                      Managed Local (default)
                    </option>
                    <option value="external_ws">External WebSocket URL</option>
                  </select>
                </div>
                {modeDraft === "managed_local" ? (
                  <div className="form-field">
                    <label htmlFor={`agent-auth-bin-${agent.id}`}>
                      Codex CLI Binary
                    </label>
                    <input
                      id={`agent-auth-bin-${agent.id}`}
                      className="field-input inbox-field-control mono-ref"
                      value={binaryDraft}
                      onChange={(e) => {
                        setBinaryDraft(e.target.value);
                        setBinaryTouched(true);
                      }}
                      placeholder="codex"
                    />
                  </div>
                ) : (
                  <>
                    <div className="form-field">
                      <label htmlFor={`agent-auth-ws-${agent.id}`}>
                        External WebSocket URL
                      </label>
                      <input
                        id={`agent-auth-ws-${agent.id}`}
                        className="field-input inbox-field-control mono-ref"
                        value={wsUrlDraft}
                        onChange={(e) => setWsUrlDraft(e.target.value)}
                        placeholder="wss://codex.example.com"
                      />
                    </div>
                    <div className="form-field">
                      <label htmlFor={`agent-auth-secret-${agent.id}`}>
                        Optional Auth Token{" "}
                        {authItem.has_saved_secret
                          ? "(saved — leave blank to keep)"
                          : ""}
                      </label>
                      <input
                        id={`agent-auth-secret-${agent.id}`}
                        type="password"
                        autoComplete="off"
                        className="field-input inbox-field-control mono-ref"
                        value={secretDraft}
                        onChange={(e) => setSecretDraft(e.target.value)}
                        placeholder="Enter bearer token..."
                      />
                    </div>
                  </>
                )}
              </>
            ) : null}

            {authItem.runtime_kind === "antigravity" ? (
              <div className="form-field">
                <label htmlFor={`agent-auth-bin-${agent.id}`}>
                  Antigravity CLI Binary
                </label>
                <input
                  id={`agent-auth-bin-${agent.id}`}
                  className="field-input inbox-field-control mono-ref"
                  value={binaryDraft}
                  onChange={(e) => {
                    setBinaryDraft(e.target.value);
                    setBinaryTouched(true);
                  }}
                  placeholder="agy"
                />
              </div>
            ) : null}

            {authItem.runtime_kind === "cursor_cloud" ? (
              <>
                <div className="form-field">
                  <label htmlFor={`agent-auth-mode-${agent.id}`}>
                    Connection Mode
                  </label>
                  <select
                    id={`agent-auth-mode-${agent.id}`}
                    className="field-select inbox-field-control"
                    value={modeDraft}
                    onChange={(e) => {
                      setModeDraft(e.target.value);
                      setSecretDraft("");
                    }}
                  >
                    <option value="local_acp">
                      Local CLI via Browser OAuth (default)
                    </option>
                    <option value="cloud_api">
                      Cloud REST API Key (optional fallback)
                    </option>
                  </select>
                </div>
                {modeDraft === "local_acp" ? (
                  <div className="form-field">
                    <label htmlFor={`agent-auth-bin-${agent.id}`}>
                      Cursor CLI Binary
                    </label>
                    <input
                      id={`agent-auth-bin-${agent.id}`}
                      className="field-input inbox-field-control mono-ref"
                      value={binaryDraft}
                      onChange={(e) => {
                        setBinaryDraft(e.target.value);
                        setBinaryTouched(true);
                      }}
                      placeholder="cursor-agent"
                    />
                  </div>
                ) : (
                  <>
                    <div className="form-field">
                      <label htmlFor={`agent-auth-api-${agent.id}`}>
                        Cursor Cloud API Base URL
                      </label>
                      <input
                        id={`agent-auth-api-${agent.id}`}
                        className="field-input inbox-field-control mono-ref"
                        value={apiBaseDraft}
                        onChange={(e) => setApiBaseDraft(e.target.value)}
                        placeholder="https://api.cursor.com"
                      />
                    </div>
                    <div className="form-field">
                      <label htmlFor={`agent-auth-secret-${agent.id}`}>
                        Cursor Cloud API Key{" "}
                        {authItem.has_saved_secret
                          ? "(saved — leave blank to keep)"
                          : ""}
                      </label>
                      <input
                        id={`agent-auth-secret-${agent.id}`}
                        type="password"
                        autoComplete="off"
                        className="field-input inbox-field-control mono-ref"
                        value={secretDraft}
                        onChange={(e) => setSecretDraft(e.target.value)}
                        placeholder="Enter Cursor Cloud API key..."
                      />
                    </div>
                  </>
                )}
              </>
            ) : null}

            <div className="provider-advanced-footer">
              <button
                type="submit"
                className="inbox-btn inbox-btn-primary roster-btn-sm"
                disabled={isBusy}
              >
                {updateMutation.isPending ? "Saving..." : "Save Settings"}
              </button>
            </div>
          </form>
        ) : null}
      </div>

      {modalOpen ? (
        <AgentBrowserAuthModal
          agent={agent}
          authItem={authItem}
          session={authSession}
          isStarting={authStartPending}
          startError={authStartError}
          onSessionUpdate={setAuthSession}
          onCancelOrClose={handleCloseModal}
          onCompleted={refreshAll}
        />
      ) : null}
    </section>
  );
}
