import { SensitiveText } from "../../components/SensitiveText";
import {
  agentAuthStatusPillClass,
  formatAgentAuthStatusLabel,
} from "../../lib/agentAuth";
import { formatRelativeTime } from "../../lib/format";
import type { AgentHarnessAuthItem } from "../../types";
import { formatModeLabel } from "./harnessAuth";

export function HarnessAuthSummary({
  authItem,
}: {
  authItem: AgentHarnessAuthItem;
}) {
  return (
    <>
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
          <SensitiveText
            value={authItem.account_hint}
            label="account"
            className="provider-account-hint"
          />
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
    </>
  );
}
