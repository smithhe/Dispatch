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
  ProviderAuthSessionSnapshot,
  RuntimeKind,
  RuntimeProviderItem,
  RuntimeProviderStatus,
} from "../types";

export function formatProviderStatusLabel(
  status: RuntimeProviderStatus,
): string {
  switch (status) {
    case "connected":
      return "Connected";
    case "auth_required":
      return "Sign in required";
    case "binary_missing":
      return "CLI not found";
    case "unconfigured":
      return "Not configured";
    case "error":
      return "Error";
  }
}

export function providerStatusPillClass(
  status: RuntimeProviderStatus,
): string {
  switch (status) {
    case "connected":
      return "pill pill-done";
    case "auth_required":
      return "pill pill-blocked";
    case "binary_missing":
    case "error":
      return "pill pill-stopped";
    case "unconfigured":
      return "pill";
  }
}

export function isSafeHttpsUrl(raw: string | null | undefined): boolean {
  if (!raw) return false;
  try {
    const parsed = new URL(raw);
    return (
      parsed.protocol === "https:" &&
      parsed.username === "" &&
      parsed.password === ""
    );
  } catch {
    return false;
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
      ? "Cloud REST API"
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

interface ProviderCardProps {
  provider: RuntimeProviderItem;
  onStartBrowserSignIn: (provider: RuntimeProviderItem) => void;
  onMutated: () => void;
}

function ProviderCard({
  provider,
  onStartBrowserSignIn,
  onMutated,
}: ProviderCardProps) {
  const api = useWorkspaceApi();
  const [advancedOpen, setAdvancedOpen] = useState(false);

  const [modeDraft, setModeDraft] = useState(provider.mode);
  const [binaryDraft, setBinaryDraft] = useState(provider.binary_path ?? "");
  const [binaryTouched, setBinaryTouched] = useState(false);
  const [wsUrlDraft, setWsUrlDraft] = useState(provider.ws_url ?? "");
  const [apiBaseDraft, setApiBaseDraft] = useState(
    provider.api_base_url ?? "https://api.cursor.com",
  );
  const [appDataDirDraft, setAppDataDirDraft] = useState(
    provider.app_data_dir ?? "",
  );
  const [appDataDirTouched, setAppDataDirTouched] = useState(false);
  const [inheritHomeDraft, setInheritHomeDraft] = useState(
    provider.inherit_user_home,
  );
  const [secretDraft, setSecretDraft] = useState("");
  const [feedback, setFeedback] = useState<{
    kind: "success" | "error";
    text: string;
  } | null>(null);

  useEffect(() => {
    setModeDraft(provider.mode);
    setBinaryDraft(provider.binary_path ?? "");
    setBinaryTouched(false);
    setWsUrlDraft(provider.ws_url ?? "");
    setApiBaseDraft(provider.api_base_url ?? "https://api.cursor.com");
    setAppDataDirDraft(provider.app_data_dir ?? "");
    setAppDataDirTouched(false);
    setInheritHomeDraft(provider.inherit_user_home);
  }, [
    provider.mode,
    provider.binary_path,
    provider.ws_url,
    provider.api_base_url,
    provider.app_data_dir,
    provider.inherit_user_home,
  ]);

  const updateMutation = useMutation({
    mutationFn: () => {
      const trimmedSecret = secretDraft.trim();
      const trimmedBinary = binaryDraft.trim();
      const trimmedWs = wsUrlDraft.trim();
      const trimmedApiBase = apiBaseDraft.trim();
      const trimmedAppDataDir = appDataDirDraft.trim();

      const supportsSecretMode =
        (provider.runtime_kind === "codex" && modeDraft === "external_ws") ||
        (provider.runtime_kind === "cursor_cloud" && modeDraft === "cloud_api");
      const usesLocalBinary =
        (provider.runtime_kind === "codex" && modeDraft === "managed_local") ||
        provider.runtime_kind === "antigravity" ||
        (provider.runtime_kind === "cursor_cloud" && modeDraft === "local_acp");

      const isAntigravity = provider.runtime_kind === "antigravity";
      const sendAppDataDir =
        isAntigravity && !inheritHomeDraft && appDataDirTouched;

      return api.updateProvider(provider.runtime_kind, {
        mode: modeDraft,
        binary_path:
          usesLocalBinary && binaryTouched
            ? trimmedBinary || undefined
            : undefined,
        clear_binary_path:
          usesLocalBinary && binaryTouched && !trimmedBinary,
        ws_url:
          provider.runtime_kind === "codex" && modeDraft === "external_ws"
            ? trimmedWs || undefined
            : undefined,
        clear_ws_url:
          provider.runtime_kind === "codex" &&
          modeDraft === "external_ws" &&
          !trimmedWs,
        api_base_url:
          provider.runtime_kind === "cursor_cloud" && modeDraft === "cloud_api"
            ? trimmedApiBase || undefined
            : undefined,
        clear_api_base_url:
          provider.runtime_kind === "cursor_cloud" &&
          modeDraft === "cloud_api" &&
          !trimmedApiBase,
        app_data_dir: sendAppDataDir
          ? trimmedAppDataDir || undefined
          : undefined,
        clear_app_data_dir:
          isAntigravity &&
          (inheritHomeDraft || (appDataDirTouched && !trimmedAppDataDir)),
        inherit_user_home: isAntigravity ? inheritHomeDraft : undefined,
        secret:
          supportsSecretMode && trimmedSecret ? trimmedSecret : undefined,
      });
    },
    onSuccess: () => {
      setSecretDraft("");
      setBinaryTouched(false);
      setAppDataDirTouched(false);
      setFeedback({
        kind: "success",
        text: `Saved ${provider.display_name} configuration.`,
      });
      onMutated();
    },
    onError: (err) => {
      setFeedback({
        kind: "error",
        text:
          err instanceof ApiError
            ? err.message
            : `Failed to save ${provider.display_name} configuration.`,
      });
    },
  });

  const testMutation = useMutation({
    mutationFn: () => api.testProvider(provider.runtime_kind),
    onSuccess: (updated) => {
      if (updated.status === "connected") {
        setFeedback({
          kind: "success",
          text: `${provider.display_name} connection verified.`,
        });
      } else if (updated.last_error) {
        // Keep probe errors visible for env-only providers; `showFeedback` deduplicates
        // against `provider.last_error` once DB-backed providers refetch.
        setFeedback({
          kind: "error",
          text: updated.last_error,
        });
      } else {
        setFeedback({
          kind: "error",
          text: `${provider.display_name} status: ${formatProviderStatusLabel(updated.status)}.`,
        });
      }
      onMutated();
    },
    onError: (err) => {
      setFeedback({
        kind: "error",
        text:
          err instanceof ApiError
            ? err.message
            : `Unable to test ${provider.display_name} connection.`,
      });
    },
  });

  const disconnectMutation = useMutation({
    mutationFn: () => api.deleteProviderCredentials(provider.runtime_kind),
    onSuccess: (updated) => {
      setSecretDraft("");
      if (updated.last_error) {
        setFeedback(null);
      } else {
        setFeedback({
          kind: "success",
          text: `Signed out of ${provider.display_name}.`,
        });
      }
      onMutated();
    },
    onError: (err) => {
      setFeedback({
        kind: "error",
        text:
          err instanceof ApiError
            ? err.message
            : `Unable to sign out of ${provider.display_name}.`,
      });
    },
  });

  const capChips = [
    { label: "Streaming", active: provider.capabilities.supports_streaming },
    {
      label: "Worktree Edits",
      active: provider.capabilities.supports_worktree_edits,
    },
    { label: "MCP", active: provider.capabilities.supports_mcp },
    {
      label: "Live Approvals",
      active: provider.capabilities.supports_live_approvals,
    },
  ];

  const isBusy =
    updateMutation.isPending ||
    testMutation.isPending ||
    disconnectMutation.isPending;

  const showFeedback =
    feedback !== null &&
    !(feedback.kind === "error" && provider.last_error === feedback.text);

  return (
    <article
      className="settings-card provider-card"
      aria-label={`${provider.display_name} provider`}
    >
      <div className="settings-card-head">
        <div className="provider-card-title-group">
          <h3 className="settings-card-title">{provider.display_name}</h3>
          <span className="provider-mode-caption">
            {formatModeLabel(provider.runtime_kind, provider.mode)}
          </span>
        </div>
        <span className={providerStatusPillClass(provider.status)}>
          {formatProviderStatusLabel(provider.status)}
        </span>
      </div>

      <div className="provider-meta-row">
        {provider.account_hint ? (
          <span className="provider-account-hint" title={provider.account_hint}>
            {provider.account_hint}
          </span>
        ) : null}
        {provider.last_verified_at ? (
          <span className="provider-verified-meta">
            Verified {formatRelativeTime(provider.last_verified_at)}
          </span>
        ) : null}
        {provider.has_saved_secret ? (
          <span className="roster-runtime-tag">Credential saved</span>
        ) : null}
      </div>

      <div
        className="provider-cap-chips"
        aria-label={`${provider.display_name} capabilities`}
      >
        {capChips.map((chip) => (
          <span
            key={chip.label}
            className={`provider-cap-chip${chip.active ? " is-supported" : " is-unsupported"}`}
          >
            {chip.label}
          </span>
        ))}
      </div>

      {provider.last_error ? (
        <div className="form-error" role="alert">
          {provider.last_error}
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
        {provider.supports_browser_auth ? (
          <button
            type="button"
            className="inbox-btn inbox-btn-primary roster-btn-sm"
            disabled={isBusy || !provider.binary_found}
            title={
              !provider.binary_found
                ? `Install ${provider.binary_path ?? "CLI"} on this host to sign in`
                : `Sign in to ${provider.display_name} via official browser OAuth`
            }
            onClick={() => {
              setFeedback(null);
              onStartBrowserSignIn(provider);
            }}
          >
            {provider.status === "connected"
              ? "Re-authenticate"
              : "Sign In with Browser"}
          </button>
        ) : null}

        <button
          type="button"
          className="inbox-btn roster-btn-sm"
          disabled={isBusy}
          onClick={() => {
            setFeedback(null);
            testMutation.mutate();
          }}
        >
          {testMutation.isPending ? "Testing..." : "Test Connection"}
        </button>

        {provider.status === "connected" || provider.has_saved_secret ? (
          <button
            type="button"
            className="inbox-btn roster-btn-sm"
            disabled={isBusy}
            onClick={() => {
              setFeedback(null);
              disconnectMutation.mutate();
            }}
          >
            {disconnectMutation.isPending ? "Signing Out..." : "Sign Out"}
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
              if (prev) {
                setSecretDraft("");
              }
              return !prev;
            })
          }
        >
          <span>Advanced</span>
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
            {provider.runtime_kind === "codex" ? (
              <>
                <div className="form-field">
                  <label htmlFor="provider-codex-mode">Connection Mode</label>
                  <select
                    id="provider-codex-mode"
                    className="field-select inbox-field-control"
                    value={modeDraft}
                    onChange={(e) => {
                      setModeDraft(e.target.value);
                      setSecretDraft("");
                      setBinaryDraft(provider.binary_path ?? "");
                      setBinaryTouched(false);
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
                    <label htmlFor="provider-codex-bin">Codex CLI Binary</label>
                    <input
                      id="provider-codex-bin"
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
                      <label htmlFor="provider-codex-ws">
                        External WebSocket URL
                      </label>
                      <input
                        id="provider-codex-ws"
                        className="field-input inbox-field-control mono-ref"
                        value={wsUrlDraft}
                        onChange={(e) => setWsUrlDraft(e.target.value)}
                        placeholder="ws://127.0.0.1:4500 or wss://codex.example.com"
                      />
                    </div>
                    <div className="form-field">
                      <label htmlFor="provider-codex-token">
                        Optional Auth Token{" "}
                        {provider.has_saved_secret
                          ? "(saved — leave blank to keep)"
                          : ""}
                      </label>
                      <input
                        id="provider-codex-token"
                        type="password"
                        autoComplete="off"
                        className="field-input inbox-field-control mono-ref"
                        value={secretDraft}
                        onChange={(e) => setSecretDraft(e.target.value)}
                        placeholder="Enter new bearer token..."
                      />
                    </div>
                  </>
                )}
              </>
            ) : null}

            {provider.runtime_kind === "antigravity" ? (
              <>
                <div className="form-field">
                  <label htmlFor="provider-agy-bin">
                    Antigravity CLI Binary
                  </label>
                  <input
                    id="provider-agy-bin"
                    className="field-input inbox-field-control mono-ref"
                    value={binaryDraft}
                    onChange={(e) => {
                      setBinaryDraft(e.target.value);
                      setBinaryTouched(true);
                    }}
                    placeholder="agy"
                  />
                </div>
                <div className="form-field">
                  <label htmlFor="provider-agy-dir">
                    Isolated Data Directory
                  </label>
                  <input
                    id="provider-agy-dir"
                    className="field-input inbox-field-control mono-ref"
                    value={appDataDirDraft}
                    disabled={inheritHomeDraft}
                    onChange={(e) => {
                      setAppDataDirDraft(e.target.value);
                      setAppDataDirTouched(true);
                    }}
                    placeholder="Default Dispatch-isolated data directory"
                  />
                </div>
                <label className="provider-checkbox-row">
                  <input
                    type="checkbox"
                    checked={inheritHomeDraft}
                    onChange={(e) => {
                      setInheritHomeDraft(e.target.checked);
                      if (e.target.checked) {
                        setAppDataDirTouched(false);
                      }
                    }}
                  />
                  <span>
                    Reuse host user CLI login instead of isolated directory
                  </span>
                </label>
              </>
            ) : null}

            {provider.runtime_kind === "cursor_cloud" ? (
              <>
                <div className="form-field">
                  <label htmlFor="provider-cursor-mode">Connection Mode</label>
                  <select
                    id="provider-cursor-mode"
                    className="field-select inbox-field-control"
                    value={modeDraft}
                    onChange={(e) => {
                      setModeDraft(e.target.value);
                      setSecretDraft("");
                      setBinaryDraft(provider.binary_path ?? "");
                      setBinaryTouched(false);
                    }}
                  >
                    <option value="local_acp">
                      Local CLI via Browser OAuth (cursor-agent acp, default)
                    </option>
                    <option value="cloud_api">
                      Cloud REST API Key (optional fallback)
                    </option>
                  </select>
                </div>

                {modeDraft === "local_acp" ? (
                  <div className="form-field">
                    <label htmlFor="provider-cursor-bin">
                      Cursor CLI Binary
                    </label>
                    <input
                      id="provider-cursor-bin"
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
                      <label htmlFor="provider-cursor-base-url">
                        Cursor Cloud API Base URL
                      </label>
                      <input
                        id="provider-cursor-base-url"
                        className="field-input inbox-field-control mono-ref"
                        value={apiBaseDraft}
                        onChange={(e) => setApiBaseDraft(e.target.value)}
                        placeholder="https://api.cursor.com"
                      />
                    </div>
                    <div className="form-field">
                      <label htmlFor="provider-cursor-api-key">
                        Cursor Cloud API Key{" "}
                        {provider.has_saved_secret
                          ? "(saved — leave blank to keep)"
                          : ""}
                      </label>
                      <input
                        id="provider-cursor-api-key"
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
    </article>
  );
}

interface BrowserAuthModalProps {
  provider: RuntimeProviderItem;
  session: ProviderAuthSessionSnapshot | null;
  isStarting: boolean;
  startError: string | null;
  onSessionUpdate: (snap: ProviderAuthSessionSnapshot) => void;
  onCancelOrClose: () => void;
  onCompleted: () => void;
}

function BrowserAuthModal({
  provider,
  session,
  isStarting,
  startError,
  onSessionUpdate,
  onCancelOrClose,
  onCompleted,
}: BrowserAuthModalProps) {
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
    mutationFn: (code: string) =>
      api.submitProviderAuthCode(provider.runtime_kind, { code }),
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
      api.cancelProviderAuth(provider.runtime_kind, {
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
      // Parent tracks cancellation-during-start and cancels once start settles.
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

  // Self-scheduling polling loop with AbortController & single-flight guard while session is active.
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
          .getProviderAuthStatus(
            provider.runtime_kind,
            undefined,
            controller.signal,
          )
          .then((res) => {
            if (disposed || controller.signal.aborted) return;
            if (!res.session) {
              const prev = sessionRef.current;
              if (prev) {
                onSessionUpdateRef.current({
                  ...prev,
                  status: "failed",
                  error:
                    "Sign-in session expired or the server restarted. Please retry sign-in.",
                  updated_at: new Date().toISOString(),
                });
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
  }, [api, provider.runtime_kind, session?.session_id, session?.status]);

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
          ? "Clipboard access is unavailable — right-click Open in Browser to copy the link address."
          : "Clipboard access is unavailable — copy the value manually.",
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
        aria-labelledby="provider-auth-modal-title"
      >
        <div className="modal-head">
          <h2 id="provider-auth-modal-title" className="modal-title">
            Sign in to {provider.display_name}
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
          {startError ? (
            <div className="form-error" role="alert">
              {startError}
            </div>
          ) : null}

          {!session && isStarting ? (
            <p className="view-subtitle">
              Starting official {provider.display_name} CLI sign-in flow...
            </p>
          ) : null}

          {session ? (
            <>
              {session.status === "completed" ? (
                <div className="success-banner" role="status">
                  <span>
                    <strong>Connected!</strong> {provider.display_name} is now
                    signed in and ready for live agent sessions.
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
                    <strong>{provider.display_name}</strong>.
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
                        <span>
                          Verifying authorization code &amp; completing
                          sign-in...
                        </span>
                      </div>
                    ) : (
                      <form
                        className="provider-code-form"
                        onSubmit={handleSubmitCode}
                      >
                        <div className="form-field">
                          <label htmlFor="provider-oauth-code-input">
                            Paste Authorization Code
                          </label>
                          <input
                            id="provider-oauth-code-input"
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

export function ProviderSetupPanel() {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();
  const [authModalProvider, setAuthModalProvider] =
    useState<RuntimeProviderItem | null>(null);
  const [authSession, setAuthSession] =
    useState<ProviderAuthSessionSnapshot | null>(null);
  const [authStartPending, setAuthStartPending] = useState(false);
  const [authStartError, setAuthStartError] = useState<string | null>(null);

  const startRequestSeqRef = useRef(0);
  const cancelledBeforeStartRef = useRef(false);
  const authStartPendingRef = useRef(false);
  authStartPendingRef.current = authStartPending;

  useEffect(() => {
    return () => {
      if (authStartPendingRef.current) {
        cancelledBeforeStartRef.current = true;
      }
    };
  }, []);

  const providersQuery = useQuery({
    queryKey: ["providers"],
    queryFn: ({ signal }) => api.listProviders(undefined, signal),
    staleTime: 10_000,
    retry: false,
  });

  const refreshAll = useCallback(() => {
    void queryClient.invalidateQueries({ queryKey: ["providers"] });
    void queryClient.invalidateQueries({ queryKey: ["chat-providers"] });
  }, [queryClient]);

  // Initiate `POST /auth/start` directly from the click handler rather than a mount `useEffect`
  // so React 19 `<StrictMode>` double-mounts never fire duplicate 409 start requests.
  const handleStartBrowserSignIn = useCallback(
    (provider: RuntimeProviderItem) => {
      startRequestSeqRef.current += 1;
      const reqId = startRequestSeqRef.current;
      cancelledBeforeStartRef.current = false;

      setAuthModalProvider(provider);
      setAuthStartError(null);

      if (provider.active_auth_session) {
        setAuthSession(provider.active_auth_session);
        setAuthStartPending(false);
        return;
      }

      setAuthSession(null);
      setAuthStartPending(true);

      void api
        .startProviderAuth(provider.runtime_kind)
        .then((snap) => {
          if (
            startRequestSeqRef.current !== reqId ||
            cancelledBeforeStartRef.current
          ) {
            if (isAuthSessionActive(snap)) {
              void api
                .cancelProviderAuth(provider.runtime_kind, {
                  sessionId: snap.session_id,
                })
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
              : `Failed to start ${provider.display_name} browser sign-in.`,
          );
        });
    },
    [api, refreshAll],
  );

  const handleCloseAuthModal = useCallback(() => {
    if (authStartPending) {
      cancelledBeforeStartRef.current = true;
    }
    setAuthModalProvider(null);
    setAuthSession(null);
    setAuthStartPending(false);
    setAuthStartError(null);
    refreshAll();
  }, [authStartPending, refreshAll]);

  if (providersQuery.isLoading && !providersQuery.data) {
    return (
      <section className="inbox-empty-card">
        <p className="inbox-empty-sub">Loading runtime providers...</p>
      </section>
    );
  }

  if (providersQuery.isError && !providersQuery.data) {
    return (
      <div className="offline-banner" role="status">
        <span>
          {providersQuery.error instanceof ApiError &&
          providersQuery.error.status === 401
            ? "Owner sign-in is required to configure runtime providers."
            : "Unable to load runtime providers from dispatch-server."}
        </span>
        <button
          type="button"
          className="btn btn-sm"
          onClick={() => void providersQuery.refetch()}
        >
          Retry
        </button>
      </div>
    );
  }

  const providers = providersQuery.data?.providers ?? [];

  return (
    <div
      className="settings-stack"
      role="tabpanel"
      aria-label="Runtime Providers"
    >
      <div className="providers-intro-row">
        <p className="pref-toggle-hint">
          Connect local CLI harnesses with official browser sign-in — no manual
          API keys required. Changes take effect immediately without restarting
          Dispatch.
        </p>
      </div>

      <div className="providers-grid">
        {providers.map((provider) => (
          <ProviderCard
            key={provider.runtime_kind}
            provider={provider}
            onStartBrowserSignIn={handleStartBrowserSignIn}
            onMutated={refreshAll}
          />
        ))}
      </div>

      {authModalProvider ? (
        <BrowserAuthModal
          provider={authModalProvider}
          session={authSession}
          isStarting={authStartPending}
          startError={authStartError}
          onSessionUpdate={setAuthSession}
          onCancelOrClose={handleCloseAuthModal}
          onCompleted={refreshAll}
        />
      ) : null}
    </div>
  );
}
