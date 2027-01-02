import { useState } from "react";
import { CopyErrorButton } from "../../../components/CopyErrorButton";
import {
  formatTurnWorkDuration,
  isToolIdentifier,
  type ChatToolCallCardState,
  type DerivedTurnStatus,
} from "../../../lib/chatRuntime";
import type { AgentChatTurnItem } from "../../../types";
import { failedToolDetails, truncatePreview } from "./chatPanelModel";

export function ToolCallCard({
  card,
  sessionId,
}: {
  card: ChatToolCallCardState;
  sessionId?: string;
}) {
  const [expanded, setExpanded] = useState(false);
  // Shown in full below the header, so it is not repeated as a preview or as output.
  const failureReason =
    card.status === "failed" ? card.completedSummary : undefined;
  const output = failureReason ? undefined : card.completedSummary;
  const hasDetails = Boolean(card.startedSummary || output);
  const preview = failureReason
    ? ""
    : truncatePreview(output ?? card.startedSummary);
  const isReasoning = card.kind === "reasoning";

  return (
    <div
      className={`chat-tool-card is-${card.status} is-kind-${card.kind}`}
      data-testid={`tool-card-${card.callId}`}
    >
      <div className="chat-tool-card-head">
        {isReasoning ? (
          <span
            className={`pill ${
              card.status === "running"
                ? "pill-running"
                : card.status === "failed"
                  ? "pill-stopped"
                  : "chat-reasoning-pill"
            }`}
          >
            {card.status === "running"
              ? "Thinking"
              : card.status === "failed"
                ? "Reasoning Failed"
                : "Reasoning"}
          </span>
        ) : (
          <>
            <span
              className={`pill ${
                card.status === "running"
                  ? "pill-running"
                  : card.status === "succeeded"
                    ? "pill-done"
                    : "pill-stopped"
              }`}
            >
              {card.status === "running"
                ? "Running"
                : card.status === "succeeded"
                  ? "Done"
                  : "Failed"}
            </span>
            <span
              className={`chat-tool-name${card.displayName === card.toolName || isToolIdentifier(card.displayName) ? " is-mono" : ""}`}
              title={card.toolName}
            >
              {card.displayName}
            </span>
          </>
        )}
        {preview && !expanded ? (
          <span className="chat-tool-preview">{preview}</span>
        ) : null}
        {card.status === "failed" ? (
          <CopyErrorButton
            subject={card.displayName}
            details={{
              title: "Tool call failed",
              failedTools: failedToolDetails([card]),
              sessionId,
              turnId: card.turnId,
              timestamp: card.completedAt ?? card.createdAt,
            }}
          />
        ) : null}
        {hasDetails ? (
          <button
            type="button"
            className="chat-tool-toggle"
            aria-expanded={expanded}
            onClick={() => setExpanded((v) => !v)}
          >
            {expanded ? "Hide details" : "Details"}
          </button>
        ) : null}
      </div>
      {failureReason ? (
        <p className="tool-failure-reason">{failureReason}</p>
      ) : null}
      {expanded && hasDetails ? (
        <div className="chat-tool-body">
          {card.startedSummary ? (
            <div className="chat-tool-section">
              <span className="chat-tool-section-label">
                {isReasoning ? "Reasoning" : "Input / Summary"}
              </span>
              <pre
                className={`chat-tool-pre${isReasoning ? " is-reasoning" : ""}`}
              >
                {card.startedSummary}
              </pre>
            </div>
          ) : null}
          {output && output !== card.startedSummary ? (
            <div className="chat-tool-section">
              <span className="chat-tool-section-label">
                {isReasoning
                  ? card.startedSummary
                    ? "Summary"
                    : "Reasoning"
                  : "Output"}
              </span>
              <pre
                className={`chat-tool-pre${isReasoning ? " is-reasoning" : ""}`}
              >
                {output}
              </pre>
            </div>
          ) : null}
        </div>
      ) : null}
    </div>
  );
}

export interface ChatToolWorkGroupProps {
  groupKey: string;
  tools: readonly ChatToolCallCardState[];
  turnId?: string;
  turn?: AgentChatTurnItem;
  derivedStatus?: DerivedTurnStatus;
  activeTurnId?: string;
  sessionId?: string;
  isExpanded: boolean;
  onToggleExpand: (groupKey: string) => void;
}

export function ChatToolWorkGroup({
  groupKey,
  tools,
  turnId,
  turn,
  derivedStatus,
  activeTurnId,
  sessionId,
  isExpanded,
  onToggleExpand,
}: ChatToolWorkGroupProps) {
  if (tools.length === 0) return null;
  const isGroupActive =
    Boolean(turnId && activeTurnId === turnId) ||
    derivedStatus === "running" ||
    derivedStatus === "queued" ||
    derivedStatus === "awaiting_approval" ||
    tools.some((tc) => tc.status === "running");
  const failedTools = tools.filter((tc) => tc.status === "failed");
  const runningTool = tools.find((tc) => tc.status === "running");
  const durationLabel = !isGroupActive
    ? formatTurnWorkDuration(turn?.started_at, turn?.completed_at)
    : null;
  const reasoningItems = tools.filter((tc) => tc.kind === "reasoning");
  const realToolItems = tools.filter((tc) => tc.kind !== "reasoning");
  const countParts: string[] = [];
  if (realToolItems.length > 0) {
    countParts.push(
      `${realToolItems.length} tool ${realToolItems.length === 1 ? "call" : "calls"}`,
    );
  }
  if (reasoningItems.length > 0) {
    countParts.push(`${reasoningItems.length} reasoning`);
  }
  const countLabel = countParts.join(" · ");
  const summaryText = isGroupActive
    ? `Working · ${countLabel}${runningTool ? ` · ${runningTool.displayName}` : ""}`
    : `Worked${durationLabel ? ` for ${durationLabel}` : ""} · ${countLabel}`;

  return (
    <div
      className={`chat-work-summary${isGroupActive ? " is-working" : ""}${failedTools.length > 0 ? " has-failed" : ""}`}
    >
      <button
        type="button"
        className="chat-work-summary-btn"
        aria-expanded={isExpanded}
        onClick={() => onToggleExpand(groupKey)}
      >
        <span
          className={`chat-work-summary-chevron${isExpanded ? " is-open" : ""}`}
          aria-hidden="true"
        >
          ▸
        </span>
        {isGroupActive ? (
          <span className="chat-subagent-spinner" aria-hidden="true" />
        ) : null}
        <span className="chat-work-summary-label">{summaryText}</span>
        {failedTools.length > 0 ? (
          <span className="chat-work-summary-failed">
            ({failedTools.length} failed)
          </span>
        ) : null}
      </button>
      {isExpanded ? (
        <div className="chat-work-summary-cards">
          {tools.map((toolCard) => (
            <ToolCallCard
              key={toolCard.key}
              card={toolCard}
              sessionId={sessionId}
            />
          ))}
        </div>
      ) : failedTools.length > 0 ? (
        <div className="chat-work-summary-cards">
          {failedTools.map((toolCard) => (
            <ToolCallCard
              key={toolCard.key}
              card={toolCard}
              sessionId={sessionId}
            />
          ))}
        </div>
      ) : null}
    </div>
  );
}
