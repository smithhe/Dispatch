import { ModalLayer } from "../../components/ModalLayer";
import {
  useBrowserAuth,
  type AgentBrowserAuthModalProps,
} from "./useBrowserAuth";

export function AgentBrowserAuthModal(props: AgentBrowserAuthModalProps) {
  const { agent, authItem, session, isStarting, startError } = props;
  const {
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
  } = useBrowserAuth(props);

  return (
    <ModalLayer labelledBy="agent-auth-modal-title" onDismiss={handleCloseAction}>
      <div className="modal-dialog">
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
    </ModalLayer>
  );
}
