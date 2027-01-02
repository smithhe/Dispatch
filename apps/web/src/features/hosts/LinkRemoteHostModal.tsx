import { formatCountdown } from "./hostPresentation";
import { useHostPairing, type LinkRemoteHostModalProps } from "./useHostPairing";

export function LinkRemoteHostModal(props: LinkRemoteHostModalProps) {
  const { onClose } = props;
  const {
    labelDraft,
    setLabelDraft,
    pairing,
    pairingError,
    copiedCmd,
    copyError,
    nowMs,
    newlyLinkedHost,
    isExpired,
    createTokenMutation,
    handleCopyCommand,
  } = useHostPairing(props);

  return (
    <div className="modal-backdrop" role="presentation">
      <div
        className="modal-dialog"
        role="dialog"
        aria-modal="true"
        aria-labelledby="link-remote-host-title"
      >
        <div className="modal-head">
          <h2 id="link-remote-host-title" className="modal-title">
            Link Remote Host
          </h2>
          <button
            type="button"
            className="btn btn-sm btn-ghost"
            onClick={onClose}
          >
            Close
          </button>
        </div>

        <div className="modal-body">
          {newlyLinkedHost ? (
            <div className="success-banner" role="status">
              <span>
                <strong>{newlyLinkedHost.name}</strong> is now linked and online!
                You can assign agents to this host and authenticate each
                agent&apos;s harness directly in Agent Settings.
              </span>
            </div>
          ) : !pairing ? (
            <form
              onSubmit={(e) => {
                e.preventDefault();
                createTokenMutation.mutate();
              }}
            >
              <p className="view-subtitle">
                Run <code>dispatch-host</code> on a remote machine to connect
                back to Dispatch over an authenticated outbound WebSocket tunnel
                with zero inbound ports required.
              </p>
              <div className="form-field">
                <label htmlFor="pairing-host-name">
                  Host name (optional)
                </label>
                <input
                  id="pairing-host-name"
                  className="field-input inbox-field-control"
                  value={labelDraft}
                  onChange={(e) => setLabelDraft(e.target.value)}
                  placeholder="e.g. Build Box, macOS Studio, GPU Worker"
                  maxLength={80}
                />
              </div>
              {pairingError ? (
                <div className="form-error" role="alert">
                  {pairingError}
                </div>
              ) : null}
              <div className="modal-footer">
                <button
                  type="button"
                  className="inbox-btn"
                  onClick={onClose}
                >
                  Cancel
                </button>
                <button
                  type="submit"
                  className="inbox-btn inbox-btn-primary"
                  disabled={createTokenMutation.isPending}
                >
                  {createTokenMutation.isPending
                    ? "Generating..."
                    : "Generate Pairing Command"}
                </button>
              </div>
            </form>
          ) : (
            <>
              <p className="view-subtitle">
                Run this one-time command on your remote host. Credentials stay
                strictly local to that machine — CLI OAuth tokens never leave
                the host.
              </p>

              <div className="host-pairing-cmd-box">
                <div className="host-pairing-cmd-head">
                  <span className="provider-device-code-label">
                    One-time pairing command
                  </span>
                  <span className="provider-verified-meta">
                    {isExpired
                      ? "Token expired — regenerate to continue"
                      : `Expires in ${formatCountdown(pairing.expires_at, nowMs)}`}
                  </span>
                </div>
                <pre className="host-pairing-cmd-pre">{pairing.command}</pre>
                <div className="provider-auth-url-actions">
                  <button
                    type="button"
                    className="inbox-btn inbox-btn-primary roster-btn-sm"
                    disabled={isExpired}
                    onClick={() => void handleCopyCommand()}
                  >
                    {copiedCmd ? "Copied!" : "Copy Command"}
                  </button>
                  <button
                    type="button"
                    className="inbox-btn roster-btn-sm"
                    disabled={createTokenMutation.isPending}
                    onClick={() => createTokenMutation.mutate()}
                  >
                    Regenerate Token
                  </button>
                </div>
              </div>

              {pairingError ? (
                <div className="form-error" role="alert">
                  {pairingError}
                </div>
              ) : null}

              {copyError ? (
                <div className="form-error" role="alert">
                  {copyError}
                </div>
              ) : null}

              {!isExpired ? (
                <div className="provider-auth-loading" role="status">
                  <span className="provider-auth-spinner" aria-hidden="true" />
                  <span>Waiting for remote host to connect...</span>
                </div>
              ) : null}
            </>
          )}
        </div>

        {pairing || newlyLinkedHost ? (
          <div className="modal-footer">
            <button
              type="button"
              className="inbox-btn inbox-btn-primary"
              onClick={onClose}
            >
              Done
            </button>
          </div>
        ) : null}
      </div>
    </div>
  );
}
