import type { useNavigate } from "@tanstack/react-router";
import { ActivityKindIcon } from "../../components/ActivityKindIcon";
import { formatRelativeTime, formatRuntimeLabel } from "../../lib/format";
import {
  describeLiveActivityStatus,
  LIVE_ACTIVITY_KIND_LABELS,
  liveActivityTarget,
} from "../../lib/liveActivity";
import type { LiveActivitySummary } from "../../types";
import { agentInitials, formatElapsedShort } from "./dashboardFormat";

export function LiveRunCard({
  item,
  navigate,
}: {
  item: LiveActivitySummary;
  navigate: ReturnType<typeof useNavigate>;
}) {
  const status = describeLiveActivityStatus(item.status);
  const elapsed = formatElapsedShort(item.started_at);
  const since = `${
    status.tone === "queued" ? "Queued" : "Started"
  } ${formatRelativeTime(item.started_at)}`;
  const target = liveActivityTarget(item);

  return (
    <div role="listitem">
      <button
        type="button"
        className={`dash-run-card tone-${status.tone}`}
        disabled={!target}
        onClick={() => {
          if (target) void navigate(target);
        }}
      >
        <div className="dash-run-card-top">
          <div className="dash-run-title-wrap">
            <span
              className={`dash-run-beacon tone-${status.tone}`}
              aria-hidden="true"
            />
            <span className="dash-run-title">
              {item.title}
            </span>
          </div>
          <div className="dash-run-status-wrap">
            {status.tone === "running" ? (
              <span
                className="dash-run-elapsed"
                title={since}
              >
                {elapsed || formatRelativeTime(item.started_at)}
              </span>
            ) : (
              <span
                className={`dash-tag tone-${status.tone}`}
                title={since}
              >
                {status.label}
                {elapsed ? ` · ${elapsed}` : ""}
              </span>
            )}
            <span className="dash-chevron" aria-hidden="true">
              ›
            </span>
          </div>
        </div>

        {item.hold_reason ? (
          <div className="dash-run-hold-reason">
            <svg
              width="12"
              height="12"
              viewBox="0 0 16 16"
              fill="none"
              aria-hidden="true"
            >
              <path
                d="M8 2.25 14 13H2L8 2.25Z"
                stroke="currentColor"
                strokeWidth="1.4"
                strokeLinejoin="round"
              />
              <path
                d="M8 6.25v3M8 11.25h.01"
                stroke="currentColor"
                strokeWidth="1.4"
                strokeLinecap="round"
              />
            </svg>
            <span>{item.hold_reason}</span>
          </div>
        ) : null}

        <div className="dash-run-card-foot">
          <span className="dash-run-agent">
            <span
              className="dash-agent-monogram"
              aria-hidden="true"
            >
              {agentInitials(item.agent_name)}
            </span>
            <span className="dash-run-agent-name">
              {item.agent_name}
            </span>
          </span>
          <span className="dash-run-origin">
            <span className="dash-run-runtime">
              {formatRuntimeLabel(item.runtime)}
            </span>
            <span className="dash-run-source">
              <ActivityKindIcon kind={item.kind} />
              {LIVE_ACTIVITY_KIND_LABELS[item.kind]}
            </span>
          </span>
        </div>
      </button>
    </div>
  );
}
