import { AgentBrowserAuthModal } from "../features/harnessAuth/AgentBrowserAuthModal";
import { HarnessAuthSettings } from "../features/harnessAuth/HarnessAuthSettings";
import { HarnessAuthSummary } from "../features/harnessAuth/HarnessAuthSummary";
import { useHarnessAuth } from "../features/harnessAuth/useHarnessAuth";
import type { OwnerAgentDetail } from "../types";

export {
  agentAuthStatusPillClass,
  formatAgentAuthStatusLabel,
} from "../lib/agentAuth";

interface AgentHarnessAuthCardProps {
  agent: OwnerAgentDetail;
  onNavigateHosts?: () => void;
}

export function AgentHarnessAuthCard({
  agent,
  onNavigateHosts,
}: AgentHarnessAuthCardProps) {
  const auth = useHarnessAuth(agent);
  const {
    authQuery,
    authItem,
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
  } = auth;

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
      <HarnessAuthSummary authItem={authItem} />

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

      <HarnessAuthSettings
        agent={agent}
        authItem={authItem}
        auth={auth}
        isBusy={isBusy}
      />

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
