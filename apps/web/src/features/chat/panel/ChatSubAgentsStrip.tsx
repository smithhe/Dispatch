import { ModalLayer } from "../../../components/ModalLayer";
import {
  formatTurnWorkDuration,
  subAgentDetails,
} from "../../../lib/chatRuntime";
import { formatRelativeTime, formatRuntimeLabel } from "../../../lib/format";
import { formatAgentRoleLabel } from "../../../lib/formatRole";
import { formatModelDisplayLabel } from "../../../lib/modelOptions";
import type {
  AgentChatEventItem,
  AgentChatSessionSummary,
  ChatSubAgentItem,
} from "../../../types";

export function SubAgentInspector({
  agent,
  session,
  events,
  onClose,
}: {
  agent: ChatSubAgentItem;
  session: AgentChatSessionSummary;
  events: AgentChatEventItem[];
  onClose: () => void;
}) {
  const details = subAgentDetails(agent, events);
  const elapsed = formatTurnWorkDuration(agent.started_at, agent.completed_at);
  const summary =
    agent.summary !== details.task && agent.summary !== details.output
      ? agent.summary
      : undefined;
  return (
    <ModalLayer labelledBy="subagent-title" onDismiss={onClose}>
      <div className="modal-dialog modal-dialog-wide">
        <div className="modal-head">
          <h2 className="modal-title" id="subagent-title">
            {formatAgentRoleLabel(agent.role)}
          </h2>
          <button
            className="btn btn-sm btn-ghost"
            type="button"
            onClick={onClose}
          >
            Close
          </button>
        </div>
        <div className="modal-body chat-subagent-detail">
          <div className="chat-subagent-detail-meta">
            <span
              className={`pill ${agent.status === "completed" ? "pill-done" : agent.status === "failed" ? "pill-stopped" : "pill-running"}`}
            >
              {agent.status}
            </span>
            <code className="mono-ref">{agent.id}</code>
            <span>Started {formatRelativeTime(agent.started_at)}</span>
            {agent.completed_at && (
              <span>Completed {formatRelativeTime(agent.completed_at)}</span>
            )}
            {elapsed && <span>Elapsed {elapsed}</span>}
          </div>
          <dl className="subagent-fields">
            <dt>{details.runtime ? "Harness" : "Session harness"}</dt>
            <dd>
              {formatRuntimeLabel(
                details.runtime ?? session.agent_runtime_kind,
              )}
            </dd>
            <dt>{details.model ? "Model" : "Session model"}</dt>
            <dd>
              {formatModelDisplayLabel(details.model ?? session.agent_model) ||
                "Harness default"}
            </dd>
            <dt>Task</dt>
            <dd>
              {details.task ||
                (agent.status === "running" && summary) ||
                "No task reported."}
            </dd>
            {summary && (details.task || agent.status !== "running") && (
              <>
                <dt>Latest summary</dt>
                <dd>{summary}</dd>
              </>
            )}
            <dt>Output</dt>
            <dd>
              {details.output ||
                (agent.status === "running"
                  ? "Awaiting output…"
                  : "No separate output reported.")}
            </dd>
          </dl>
        </div>
      </div>
    </ModalLayer>
  );
}

export function ChatSubAgentsStrip({
  subAgents,
  expanded,
  inspectedId,
  activeSession,
  mergedEvents,
  onToggleExpanded,
  onInspect,
  onCloseInspector,
}: {
  subAgents: readonly ChatSubAgentItem[];
  expanded: boolean;
  inspectedId: string | null;
  activeSession: AgentChatSessionSummary;
  mergedEvents: AgentChatEventItem[];
  onToggleExpanded: () => void;
  onInspect: (id: string) => void;
  onCloseInspector: () => void;
}) {
  const inspectedAgent = subAgents.find((agent) => agent.id === inspectedId);
  const runningSubAgentsCount = subAgents.filter(
    (sa) => sa.status === "running",
  ).length;

  return (
    <>
      {subAgents.length > 0 ? (
        <div className="chat-subagents-strip" aria-label="Session sub-agents">
          <button
            type="button"
            className="chat-subagents-toggle"
            aria-expanded={expanded}
            onClick={onToggleExpanded}
          >
            <span className="chat-subagents-toggle-left">
              <svg
                className={`chat-hub-snoozed-chevron${expanded ? " is-open" : ""}`}
                width="12"
                height="12"
                viewBox="0 0 16 16"
                fill="none"
                aria-hidden="true"
              >
                <path
                  d="M6 3.5L10.5 8L6 12.5"
                  stroke="currentColor"
                  strokeWidth="1.6"
                  strokeLinecap="round"
                  strokeLinejoin="round"
                />
              </svg>
              <span>Sub-agents ({subAgents.length})</span>
              {runningSubAgentsCount > 0 ? (
                <span className="chat-subagents-running-pill">
                  <span className="chat-subagent-spinner" aria-hidden="true" />
                  {runningSubAgentsCount} running
                </span>
              ) : null}
            </span>
            <span className="chat-subagents-hint">
              {expanded ? "Hide" : "Inspect"}
            </span>
          </button>
          {expanded ? (
            <ul className="chat-subagents-list">
              {subAgents.map((sa) => {
                const isDetailOpen = inspectedId === sa.id;
                return (
                  <li
                    key={sa.id}
                    className={`chat-subagent-row is-${sa.status}${isDetailOpen ? " is-expanded" : ""}`}
                  >
                    <button
                      type="button"
                      className="chat-subagent-row-btn"
                      aria-haspopup="dialog"
                      onClick={() => onInspect(sa.id)}
                    >
                      <span
                        className={`chat-subagent-status-icon is-${sa.status}`}
                        aria-label={sa.status}
                      >
                        {sa.status === "running" ? (
                          <span
                            className="chat-subagent-spinner"
                            aria-hidden="true"
                          />
                        ) : sa.status === "completed" ? (
                          "✓"
                        ) : (
                          "×"
                        )}
                      </span>
                      <span className="chat-subagent-role">
                        {formatAgentRoleLabel(sa.role)}
                      </span>
                      {sa.summary ? (
                        <span className="chat-subagent-summary">
                          {sa.summary}
                        </span>
                      ) : null}
                      <span className="chat-subagent-status-label">
                        {sa.status}
                      </span>
                      <span className="roster-inline-link">Inspect</span>
                    </button>
                  </li>
                );
              })}
            </ul>
          ) : null}
        </div>
      ) : null}

      {inspectedAgent && (
        <SubAgentInspector
          agent={inspectedAgent}
          session={activeSession}
          events={mergedEvents}
          onClose={onCloseInspector}
        />
      )}
    </>
  );
}
