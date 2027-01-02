import type { useNavigate } from "@tanstack/react-router";
import { ActivityKindIcon } from "../../components/ActivityKindIcon";
import { SensitiveText } from "../../components/SensitiveText";
import {
  agentAuthStatusPillClass,
  formatAgentAuthStatusLabel,
} from "../../lib/agentAuth";
import { LOCAL_HOST_ID } from "../../lib/agentModelsQuery";
import { formatAutonomyModeLabel } from "../../lib/chatRuntime";
import {
  formatAgentInitials,
  formatRelativeTime,
  formatRuntimeLabel,
} from "../../lib/format";
import { formatAgentRoleLabel } from "../../lib/formatRole";
import {
  agentActivity,
  describeLiveActivityStatus,
  LIVE_ACTIVITY_KIND_LABELS,
  liveActivityTarget,
} from "../../lib/liveActivity";
import { formatModelDisplayLabel } from "../../lib/modelOptions";
import type { OwnerAgentDetail } from "../../types";
import {
  formatAvailabilityLabel,
  formatElapsedCompact,
  formatPresenceLabel,
  presenceBadgeClass,
} from "./agentPresentation";

export function AgentRosterCard({
  agent,
  agentsById,
  onConfigure,
  onChat,
  navigate,
}: {
  agent: OwnerAgentDetail;
  agentsById: ReadonlyMap<string, OwnerAgentDetail>;
  onConfigure: (agent: OwnerAgentDetail) => void;
  onChat: (agentId: string) => void;
  navigate: ReturnType<typeof useNavigate>;
}) {
  const manager = agent.reports_to
    ? agentsById.get(agent.reports_to)
    : undefined;
  const activeTokens = agent.tokens.filter((t) => t.active);
  const activity = agentActivity(agent);
  const activityStatus =
    activity && describeLiveActivityStatus(activity.status);
  const activityTarget =
    activity && liveActivityTarget(activity);
  const isHold = activityStatus?.tone === "danger";
  const elapsed = formatElapsedCompact(
    activity?.started_at,
  );

  return (
    <article
      className={`roster-card${
        isHold
          ? " roster-card-hold"
          : agent.presence === "busy"
            ? " roster-card-busy"
            : agent.presence === "idle"
              ? " roster-card-idle"
              : ""
      }`}
      aria-label={`Agent ${agent.name}`}
    >
      <div className="roster-card-head">
        <div className="roster-identity">
          <span
            className="roster-avatar"
            aria-hidden="true"
          >
            {formatAgentInitials(agent.name)}
            <span
              className={`roster-presence-dot is-${
                isHold ? "hold" : agent.presence
              }`}
            />
          </span>
          <div className="roster-identity-copy">
            <div
              className="roster-name"
              title={`Agent ID: ${agent.id}`}
            >
              {agent.name}
            </div>
            <div className="roster-role">
              {formatAgentRoleLabel(agent.role)}
            </div>
          </div>
        </div>
        <div className="roster-badges">
          <span className="roster-runtime-tag">
            {formatRuntimeLabel(agent.runtime)}
          </span>
          {agent.harness_auth_status ? (
            <button
              type="button"
              className={`${agentAuthStatusPillClass(agent.harness_auth_status)} roster-provider-pill-btn`}
              title={`Configure ${formatRuntimeLabel(agent.runtime)} on ${agent.host_name ?? "Local Host"}`}
              onClick={() => onConfigure(agent)}
            >
              {formatAgentAuthStatusLabel(
                agent.harness_auth_status,
              )}
            </button>
          ) : null}
          <span
            className={
              isHold
                ? "pill pill-stopped"
                : presenceBadgeClass(agent.presence)
            }
          >
            {isHold
              ? "Hold"
              : formatPresenceLabel(agent.presence)}
          </span>
        </div>
      </div>

      {activity && activityStatus ? (
        <button
          type="button"
          className={`roster-exec-card tone-${activityStatus.tone}`}
          disabled={!activityTarget}
          onClick={() => {
            if (activityTarget) {
              void navigate(activityTarget);
            }
          }}
        >
          <div className="roster-exec-top">
            <span className="roster-exec-status">
              <span
                className="roster-exec-dot"
                aria-hidden="true"
              />
              {activityStatus.label}
            </span>
            <span className="roster-exec-right">
              {elapsed ? (
                <span className="roster-exec-elapsed">
                  {elapsed}
                </span>
              ) : null}
              <span
                className="roster-exec-arrow"
                aria-hidden="true"
              >
                ↗
              </span>
            </span>
          </div>
          <div className="roster-exec-title">
            <span className="roster-exec-source">
              <ActivityKindIcon kind={activity.kind} />
              {LIVE_ACTIVITY_KIND_LABELS[activity.kind]}
              {" · "}
            </span>
            <span>{activity.title}</span>
          </div>
          {activity.hold_reason ? (
            <div className="roster-exec-hold-reason">
              {activity.hold_reason}
            </div>
          ) : null}
        </button>
      ) : null}

      <dl className="roster-props">
        <div className="roster-prop-row">
          <dt>Availability</dt>
          <dd
            className={`roster-prop-status is-${agent.status}`}
          >
            <span
              className="roster-prop-dot"
              aria-hidden="true"
            />
            {formatAvailabilityLabel(agent.status)}
          </dd>
        </div>
        <div className="roster-prop-row">
          <dt>Chat autonomy</dt>
          <dd>
            {formatAutonomyModeLabel(
              agent.chat_autonomy_mode,
            )}
          </dd>
        </div>
        <div className="roster-prop-row">
          <dt>Model</dt>
          <dd className={!agent.model ? "is-muted" : ""}>
            {agent.model
              ? formatModelDisplayLabel(agent.model)
              : "Default"}
            {agent.profile ? ` · ${agent.profile}` : ""}
          </dd>
        </div>
        <div className="roster-prop-row">
          <dt>Host</dt>
          <dd className="roster-host-inline">
            <span
              className={`roster-host-dot is-${agent.host_status ?? "online"}`}
              aria-hidden="true"
            />
            <span>
              {agent.host_name ??
                (agent.host_id === LOCAL_HOST_ID ||
                !agent.host_id
                  ? "Local Host"
                  : agent.host_id)}
            </span>
          </dd>
        </div>
        {agent.harness_account_hint ? (
          <div className="roster-prop-row">
            <dt>Account</dt>
            <dd>
              <SensitiveText
                value={agent.harness_account_hint}
                label={`${agent.name} account`}
              />
            </dd>
          </div>
        ) : null}
        <div className="roster-prop-row">
          <dt>Worker tokens</dt>
          <dd
            className={
              activeTokens.length === 0 ? "is-muted" : ""
            }
          >
            {activeTokens.length} active
            {agent.tokens.length > activeTokens.length
              ? ` · ${agent.tokens.length} total`
              : ""}
          </dd>
        </div>
        {agent.last_heartbeat_at ? (
          <div className="roster-prop-row">
            <dt>Heartbeat</dt>
            <dd className="roster-prop-time">
              {formatRelativeTime(agent.last_heartbeat_at)}
            </dd>
          </div>
        ) : null}
        {manager ? (
          <div className="roster-prop-row">
            <dt>Reports to</dt>
            <dd>{manager.name}</dd>
          </div>
        ) : null}
        {agent.direct_report_ids.length > 0 ? (
          <div className="roster-prop-row">
            <dt>Direct reports</dt>
            <dd>
              {agent.direct_report_ids
                .map(
                  (id) => agentsById.get(id)?.name ?? id,
                )
                .join(", ")}
            </dd>
          </div>
        ) : null}
      </dl>

      <div className="roster-card-footer">
        <button
          type="button"
          className="roster-action-btn roster-action-chat"
          onClick={() => onChat(agent.id)}
        >
          Chat
        </button>
        <button
          type="button"
          className="roster-action-btn"
          onClick={() => onConfigure(agent)}
        >
          Configure
        </button>
      </div>
    </article>
  );
}
