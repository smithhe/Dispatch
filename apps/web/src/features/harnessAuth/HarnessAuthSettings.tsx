import type { FormEvent } from "react";
import type { AgentHarnessAuthItem, OwnerAgentDetail } from "../../types";
import type { HarnessAuthState } from "./useHarnessAuth";

export function HarnessAuthSettings({
  agent,
  authItem,
  auth,
  isBusy,
}: {
  agent: OwnerAgentDetail;
  authItem: AgentHarnessAuthItem;
  auth: HarnessAuthState;
  isBusy: boolean;
}) {
  const {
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
    setFeedback,
    updateMutation,
  } = auth;

  return (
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
  );
}
