import {
  useCallback,
  useEffect,
  useId,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
  type ComponentPropsWithoutRef,
  type FormEvent,
  type KeyboardEvent as ReactKeyboardEvent,
} from "react";
import {
  useMutation,
  useMutationState,
  useQuery,
  useQueryClient,
} from "@tanstack/react-query";
import { ApiError, type ChatStreamState } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import {
  allowedAutonomyStepDownOptions,
  buildChatTranscript,
  computeSnoozeUntilIso,
  defaultCustomSnoozeInputValue,
  deriveChatRuntimeState,
  formatAutonomyModeLabel,
  formatCompactTokens,
  formatTurnWorkDuration,
  getSessionUnreadCount,
  isRoomBridgeMessage,
  isSessionSnoozed,
  isTerminalTurnStatus,
  isToolIdentifier,
  mergeSessionSummary,
  parseCustomSnoozeIso,
  subAgentDetails,
  type ChatApprovalCardState,
  type ChatToolCallCardState,
  type CommsRoomClosedCardState,
  type DerivedTurnStatus,
  type SnoozePreset,
} from "../lib/chatRuntime";
import {
  questionElementId,
  useAgentQuestionActions,
} from "../lib/agentQuestions";
import {
  reportError,
  type FailedToolDetail,
  type ReportedError,
} from "../lib/errorFormatting";
import {
  formatActionName,
  formatAgentInitials,
  formatRelativeTime,
  formatRuntimeLabel,
} from "../lib/format";
import { formatAgentRoleLabel } from "../lib/formatRole";
import { formatModelDisplayLabel } from "../lib/modelOptions";
import { useGlobalChatStream } from "../lib/globalChatStream";
import { patchQueriesData } from "../lib/queryRefresher";
import type {
  AgentChatEventItem,
  AgentChatMessageItem,
  AgentChatSessionDetailResponse,
  AgentChatSessionSummary,
  AgentChatTurnItem,
  ChatAutonomyMode,
  ChatContextUsage,
  ChatEventsListResponse,
  ChatScopeKind,
  ChatSubAgentItem,
  ChatSessionListResponse,
  ChatSkillsCatalogResponse,
  ChatTurnListResponse,
  OwnerAgentDetail,
} from "../types";
import {
  formatAgentAuthStatusLabel,
  formatProviderStatusLabel,
} from "../lib/agentAuth";
import { ActionIcon, type ActionIconName } from "./ActionIcon";
import { ChatComposer, type SlashPaletteEntry } from "./ChatComposer";
import { CopyErrorButton } from "./CopyErrorButton";
import {
  ErrorBanner,
  MAX_MESSAGE_BYTES,
  messageByteLength,
  StaleDataBanner,
  trimMessage,
} from "./ErrorBanner";
import { InlineQuestionCard } from "./InlineQuestionCard";
import { ModalLayer } from "./ModalLayer";
import { SafeMarkdown } from "./SafeMarkdown";

const INITIAL_CHAT_HISTORY_PAGE_SIZE = 30;

const FALLBACK_CHAT_SKILLS_CATALOG: ChatSkillsCatalogResponse = {
  commands: [
    {
      name: "compact",
      description: "Compact conversation context window to free up space",
    },
    {
      name: "skills",
      description: "Browse available skills and slash commands",
    },
  ],
  skills: [],
};

export interface AgentChatPanelProps {
  /** Render inside a slide-over drawer overlay or embedded directly within a page layout. */
  variant?: "drawer" | "embedded";
  /** Hide the built-in session list rail (used by ChatHubView which renders its own rich hub sidebar). */
  hideSessionRail?: boolean;
  /** Controlled active session ID (used by ChatHubView to sync selection with URL search params). */
  controlledSessionId?: string | null;
  /** Callback invoked when the active session changes. */
  onSessionSelect?: (sessionId: string | null) => void;
  /** Optional request to focus the chat composer once the target session is mounted. */
  focusComposerRequest?: { sessionId: string; seq: number } | null;
  /** Optional override to open an external New Chat dialog (e.g. from ChatHubView). */
  onOpenNewChat?: () => void;
  /** Optional callback to navigate to `/settings?tab=providers` via router (legacy fallback). */
  onNavigateProviders?: () => void;
  /** Optional callback to navigate directly to an agent's Settings panel (`/agents?configure=...`). */
  onNavigateAgentSettings?: (agentId: string) => void;
  /** Optional callback to navigate to `Settings → Hosts` (`/settings?tab=hosts`). */
  onNavigateHosts?: () => void;
  /** Optional callback to open a linked Agent Comms room. */
  onOpenCommsRoom?: (roomId: string) => void;
  /** Question to scroll to and highlight once the transcript loads (`/chat?question=...`). */
  linkedQuestionId?: string | null;
  /** Optional organization scope override. */
  orgId?: string;
  /** Optional fixed scope kind; defaults to "workspace" when creating sessions. */
  scopeKind?: ChatScopeKind;
  /** Fixed product identifier for product/project/ticket scoped panels. */
  productId?: string;
  /** Human-readable product name for header context and badges. */
  productName?: string;
  /** Fixed project identifier for project/ticket scoped panels. */
  projectId?: string;
  /** Fixed ticket identifier for ticket scoped panels. */
  ticketId?: string;
  /** Default agent to pre-select when creating a new chat session. */
  defaultAgentId?: string;
  /** When true, filter the listed chat sessions and new-chat picker to `defaultAgentId`. */
  filterByDefaultAgent?: boolean;
  /** Default pin state for newly created chat sessions (e.g. `true` for Product chats). */
  defaultPinned?: boolean;
  /** True when the parent scope (e.g., Product) is archived. */
  isScopeArchived?: boolean;
  /** Optional panel heading override. */
  heading?: string;
  /** Optional panel subheading override. */
  subheading?: string;
  /** Close handler (enables Close button and Escape dismissal in drawer mode). */
  onClose?: () => void;
  /** Whether viewing the active session should automatically advance the read cursor (default `true`). */
  autoMarkRead?: boolean;
  /** Optional callback invoked whenever the active session's turn running state changes. */
  onSessionRunningChange?: (sessionId: string, running: boolean) => void;
}

function formatScopeLabel(
  scopeKind: ChatScopeKind,
  productName?: string,
  productId?: string,
): string {
  switch (scopeKind) {
    case "workspace":
      return "Workspace";
    case "product":
      return productName ?? productId ?? "Product";
    case "project":
      return "Project";
    case "ticket":
      return "Ticket";
  }
}

function formatAgentOptionLabel(agent: OwnerAgentDetail): string {
  const parts = [agent.name, formatAgentRoleLabel(agent.role)];
  const runtimeParts = [formatRuntimeLabel(agent.runtime)];
  if (agent.model) {
    runtimeParts.push(formatModelDisplayLabel(agent.model));
  }
  const suffix = agent.status === "disabled" ? " — disabled" : "";
  return `${parts.join(" · ")} (${runtimeParts.join(" · ")})${suffix}`;
}

function formatMessageStatusLabel(
  status: AgentChatMessageItem["status"],
): string | null {
  switch (status) {
    case "completed":
      return null;
    case "unavailable":
      return "Unavailable";
    case "error":
      return "Error";
  }
}

function formatTurnStatusLabel(status: DerivedTurnStatus): string {
  switch (status) {
    case "queued":
      return "Queued";
    case "running":
      return "Running";
    case "awaiting_approval":
      return "Awaiting Approval";
    case "completed":
      return "Completed";
    case "interrupted":
      return "Interrupted";
    case "failed":
      return "Failed";
    case "unavailable":
      return "Unavailable";
  }
}

/** Session action beside the composer: icon-only there, labelled in the narrow-screen strip. */
function DockAction({
  icon,
  label,
  isOn = false,
  ...button
}: {
  icon: ActionIconName;
  label: string;
  isOn?: boolean;
} & Omit<ComponentPropsWithoutRef<"button">, "children" | "className">) {
  return (
    <button
      {...button}
      type="button"
      className={`agent-chat-dock-btn${isOn ? " is-on" : ""}`}
      aria-label={label}
      title={label}
    >
      <ActionIcon name={icon} />
      <span className="agent-chat-dock-btn-label">{label}</span>
    </button>
  );
}

function turnStatusPillClass(status: DerivedTurnStatus): string {
  switch (status) {
    case "running":
      return "pill pill-running";
    case "awaiting_approval":
    case "queued":
    case "interrupted":
      return "pill pill-blocked";
    case "completed":
      return "pill pill-done";
    case "failed":
    case "unavailable":
      return "pill pill-stopped";
  }
}

function compareChatSessions(
  a: AgentChatSessionSummary,
  b: AgentChatSessionSummary,
): number {
  if (a.pinned !== b.pinned) {
    return a.pinned ? -1 : 1;
  }
  const aMs = Date.parse(a.last_message_at);
  const bMs = Date.parse(b.last_message_at);
  const timeDiff =
    Number.isNaN(aMs) || Number.isNaN(bMs)
      ? b.last_message_at.localeCompare(a.last_message_at)
      : bMs - aMs;
  if (timeDiff !== 0) {
    return timeDiff;
  }
  return b.id.localeCompare(a.id);
}

const SEND_CHAT_TURN_MUTATION_KEY = ["chat-create-turn"] as const;
const MARK_READ_DEBOUNCE_MS = 750;
const TERMINAL_REFETCH_RETRY_DELAYS_MS = [250, 750] as const;

type ChatActionKind =
  | "rename"
  | "pin"
  | "snooze"
  | "archive"
  | "interrupt"
  | "steer"
  | "compact"
  | "rollback";

const ACTION_ERROR_TITLES: Record<ChatActionKind, string> = {
  rename: "Rename chat failed",
  pin: "Pin chat failed",
  snooze: "Snooze chat failed",
  archive: "Archive or restore chat failed",
  interrupt: "Stop turn failed",
  steer: "Steer turn failed",
  compact: "Compact context failed",
  rollback: "Checkpoint rollback failed",
};

/** Stays until it is dismissed or the same action is tried again. */
interface ChatActionError extends ReportedError {
  kind: ChatActionKind;
  turnId?: string;
  retry?: () => void;
}

/** A turn that ended without a saved agent message, so it is shown from its events. */
interface TerminalBubble {
  turnId: string;
  status: DerivedTurnStatus;
  text?: string;
  error?: string;
  endedAt?: string;
}

interface TurnActionVariables {
  requestOrgId: string | null;
  sessionId: string;
  turnId: string;
}

interface UpdateSessionVariables {
  epoch: number;
  requestOrgId: string | null;
  sessionId: string;
  title?: string;
  pinned?: boolean;
  status?: "active" | "archived";
  snoozed_until?: string;
  clear_snoozed_until?: boolean;
  needs_attention?: boolean;
}

function updateActionKind(variables: UpdateSessionVariables): ChatActionKind {
  if (variables.title !== undefined) return "rename";
  if (variables.pinned !== undefined) return "pin";
  if (variables.status !== undefined) return "archive";
  return "snooze";
}

const STREAM_ERROR_MESSAGE =
  "Live updates disconnected. New replies will not appear until you reconnect.";

function failedToolDetails(
  tools: readonly ChatToolCallCardState[] | undefined,
): FailedToolDetail[] {
  return (tools ?? [])
    .filter((tool) => tool.status === "failed")
    .map((tool) => ({
      toolName: tool.displayName,
      reason: tool.completedSummary,
    }));
}

function sendFlightKey(requestOrgId: string | null, sessionId: string): string {
  return `${requestOrgId ?? ""}:${sessionId}`;
}

function isPotentiallyDetachedSendError(error: unknown): boolean {
  return !(
    error instanceof ApiError &&
    error.status >= 400 &&
    error.status < 500 &&
    error.status !== 408
  );
}

function truncatePreview(text: string | undefined, maxLen = 120): string {
  if (!text) return "";
  const compact = text.replace(/\s+/g, " ").trim();
  if (compact.length <= maxLen) return compact;
  return `${compact.slice(0, maxLen - 1)}…`;
}

function ToolCallCard({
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

function InlineApprovalCard({
  card,
  resolving,
  error,
  sessionId,
  onApprove,
  onReject,
  onDismissError,
}: {
  card: ChatApprovalCardState;
  resolving: boolean;
  error?: ReportedError;
  sessionId?: string;
  onApprove: (cardId: string) => void;
  onReject: (cardId: string, note: string) => void;
  onDismissError: (cardId: string) => void;
}) {
  const [rejectNote, setRejectNote] = useState("");
  const canAct = card.status === "pending" && Boolean(card.decisionCardId);

  return (
    <div
      className={`chat-approval-card is-${card.status}`}
      role="region"
      aria-label={`Approval request: ${formatActionName(card.action)}`}
    >
      <div className="chat-approval-head">
        <span
          className={`pill ${
            card.status === "pending"
              ? "pill-blocked"
              : card.status === "approved"
                ? "pill-done"
                : "pill-stopped"
          }`}
        >
          {card.status === "pending"
            ? "Approval Required"
            : card.status === "approved"
              ? "Approved"
              : "Rejected"}
        </span>
        <strong className="chat-approval-action">
          {formatActionName(card.action)}
        </strong>
        {card.repository ? (
          <code className="mono-ref">{card.repository}</code>
        ) : null}
      </div>

      <p className="chat-approval-summary">{card.summary}</p>

      {card.status !== "pending" &&
      card.reason &&
      card.reason.trim() !== card.summary.trim() ? (
        <p className="chat-approval-reason">Reason: {card.reason}</p>
      ) : null}

      {error ? (
        <ErrorBanner
          details={{
            title: `Resolving approval for ${formatActionName(card.action)} failed`,
            message: error.message,
            sessionId,
            turnId: card.turnId,
            timestamp: error.at,
          }}
          onDismiss={() => onDismissError(card.key)}
        />
      ) : null}

      {canAct ? (
        <div className="chat-approval-controls">
          <input
            type="text"
            className="field-input inbox-field-control chat-approval-note"
            aria-label={`Approval note for ${formatActionName(card.action)}`}
            placeholder="Optional note (used if rejecting)"
            value={rejectNote}
            disabled={resolving}
            onChange={(e) => setRejectNote(e.target.value)}
          />
          <div className="chat-approval-buttons">
            <button
              type="button"
              className="inbox-btn inbox-btn-primary roster-btn-sm"
              disabled={resolving}
              onClick={() => onApprove(card.decisionCardId!)}
            >
              {resolving ? "Resolving..." : "Approve"}
            </button>
            <button
              type="button"
              className="inbox-btn inbox-btn-warning roster-btn-sm"
              disabled={resolving}
              onClick={() =>
                onReject(
                  card.decisionCardId!,
                  rejectNote.trim() || "Rejected from chat",
                )
              }
            >
              Reject
            </button>
          </div>
        </div>
      ) : null}
    </div>
  );
}

/** How a room this thread opened turned out. */
function RoomOutcomeCard({
  room,
  onOpenCommsRoom,
}: {
  room: CommsRoomClosedCardState;
  onOpenCommsRoom?: (roomId: string) => void;
}) {
  return (
    <section
      className="room-outcome-card"
      aria-label={`Room closed: ${room.title}`}
    >
      <div className="room-outcome-head">
        <ActionIcon name="room" />
        <strong className="room-outcome-title">{room.title}</strong>
        <span className="room-outcome-meta">
          {room.closedByAgentName
            ? `closed by ${room.closedByAgentName}`
            : "closed"}{" "}
          {formatRelativeTime(room.createdAt)}
        </span>
        {onOpenCommsRoom ? (
          <button
            type="button"
            className="room-outcome-jump"
            onClick={() => onOpenCommsRoom(room.roomId)}
          >
            View room
          </button>
        ) : (
          <a
            className="room-outcome-jump"
            href={`/comms?room=${encodeURIComponent(room.roomId)}`}
          >
            View room
          </a>
        )}
      </div>
      {room.summary ? (
        <SafeMarkdown className="room-outcome-summary" content={room.summary} />
      ) : null}
    </section>
  );
}

function UnifiedDiffViewer({ diff }: { diff: string }) {
  if (!diff.trim()) {
    return (
      <div className="chat-diff-empty">
        No file changes recorded in this turn.
      </div>
    );
  }
  const lines = diff.replace(/\r\n/g, "\n").split("\n");
  return (
    <div className="chat-diff-code" role="region" aria-label="Unified diff">
      {lines.map((line, idx) => {
        let cls = "chat-diff-line";
        if (line.startsWith("+") && !line.startsWith("+++")) {
          cls += " is-add";
        } else if (line.startsWith("-") && !line.startsWith("---")) {
          cls += " is-del";
        } else if (line.startsWith("@@")) {
          cls += " is-hunk";
        }
        return (
          <div key={idx} className={cls}>
            {line || " "}
          </div>
        );
      })}
    </div>
  );
}

function SubAgentInspector({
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

export function AgentChatPanel({
  variant = "drawer",
  hideSessionRail = false,
  controlledSessionId,
  onSessionSelect,
  focusComposerRequest = null,
  onOpenNewChat,
  onNavigateProviders,
  onNavigateAgentSettings,
  onNavigateHosts,
  onOpenCommsRoom,
  linkedQuestionId = null,
  orgId,
  scopeKind,
  productId,
  productName,
  projectId,
  ticketId,
  defaultAgentId,
  filterByDefaultAgent = false,
  defaultPinned = false,
  isScopeArchived = false,
  heading,
  subheading,
  onClose,
  autoMarkRead = true,
  onSessionRunningChange,
}: AgentChatPanelProps) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();
  const { runningSessionIds, clearSessionEvent, setSessionRunning } =
    useGlobalChatStream();
  const questionActions = useAgentQuestionActions(orgId);
  const headingId = useId();
  const isControlled = controlledSessionId !== undefined;

  const [includeArchived, setIncludeArchived] = useState(false);
  const [internalSessionId, setInternalSessionId] = useState<string | null>(
    null,
  );
  const activeSessionId = isControlled
    ? controlledSessionId
    : internalSessionId;

  function setActiveSessionId(nextId: string | null) {
    if (!isControlled) {
      setInternalSessionId(nextId);
    }
    onSessionSelect?.(nextId);
  }

  // + New Chat inline creator state
  const [creatingNew, setCreatingNew] = useState(false);
  const [internalFocusRequest, setInternalFocusRequest] = useState<{
    sessionId: string;
    seq: number;
  } | null>(null);
  const lastFocusedComposerKeyRef = useRef<string | null>(null);
  const [newAgentId, setNewAgentId] = useState<string>(defaultAgentId ?? "");
  const [newTitle, setNewTitle] = useState("");
  const [newPinned, setNewPinned] = useState(defaultPinned);
  const [newRepo, setNewRepo] = useState("");
  const [newBaseRef, setNewBaseRef] = useState("");
  const [newAutonomyOverride, setNewAutonomyOverride] = useState<
    ChatAutonomyMode | ""
  >("");
  const [createError, setCreateError] = useState<string | null>(null);

  // Sticky-bottom transcript scroll & reverse-infinite history pagination state/refs
  const transcriptRef = useRef<HTMLDivElement | null>(null);
  const transcriptContentRef = useRef<HTMLDivElement | null>(null);
  const topHistorySentinelRef = useRef<HTMLDivElement | null>(null);
  const isPinnedToBottomRef = useRef<boolean>(true);
  const isProgrammaticScrollRef = useRef<boolean>(false);
  const lastProgrammaticScrollTopRef = useRef<number | null>(null);
  const programmaticScrollRafRef = useRef<number | null>(null);
  const prevHasActiveTurnRef = useRef<boolean>(false);
  const lastScrolledSessionRef = useRef<string | null>(null);
  const [initialScrollReady, setInitialScrollReady] = useState(false);
  const [showJumpToBottom, setShowJumpToBottom] = useState(false);
  const [expandedWorkGroups, setExpandedWorkGroups] = useState<
    Record<string, boolean>
  >({});

  const scheduleProgrammaticScrollReset = useCallback(() => {
    if (programmaticScrollRafRef.current !== null) {
      window.cancelAnimationFrame(programmaticScrollRafRef.current);
    }
    programmaticScrollRafRef.current = window.requestAnimationFrame(() => {
      programmaticScrollRafRef.current = null;
      isProgrammaticScrollRef.current = false;
      lastProgrammaticScrollTopRef.current = null;
    });
  }, []);

  const pinElementToBottom = useCallback(
    (el: HTMLDivElement) => {
      isProgrammaticScrollRef.current = true;
      el.scrollTop = el.scrollHeight;
      lastProgrammaticScrollTopRef.current = el.scrollTop;
      scheduleProgrammaticScrollReset();
    },
    [scheduleProgrammaticScrollReset],
  );

  const [loadedMessagesById, setLoadedMessagesById] = useState<
    Record<string, AgentChatMessageItem>
  >({});
  const [olderMessagesHasMore, setOlderMessagesHasMore] = useState<
    boolean | null
  >(null);
  const [olderMessagesOldestSeq, setOlderMessagesOldestSeq] = useState<
    number | null
  >(null);
  const [loadingOlderMessages, setLoadingOlderMessages] = useState(false);
  const [olderLoadError, setOlderLoadError] = useState<string | null>(null);
  const [loadedTurnsById, setLoadedTurnsById] = useState<
    Record<string, AgentChatTurnItem>
  >({});
  const [olderTurnsHasMore, setOlderTurnsHasMore] = useState<boolean | null>(
    null,
  );
  const [olderTurnsOldestSeq, setOlderTurnsOldestSeq] = useState<number | null>(
    null,
  );
  const [scrollRestoreNonce, setScrollRestoreNonce] = useState(0);
  const loadingOlderRef = useRef(false);
  const olderLoadEpochRef = useRef(0);
  const loadedMessageIdsRef = useRef<Set<string>>(new Set());
  const loadedTurnIdsRef = useRef<Set<string>>(new Set());
  const pendingScrollRestoreRef = useRef<{
    prevScrollHeight: number;
    prevScrollTop: number;
  } | null>(null);

  const scrollTranscriptToBottom = useCallback(() => {
    const el = transcriptRef.current;
    if (!el) return;
    isPinnedToBottomRef.current = true;
    setShowJumpToBottom(false);
    pinElementToBottom(el);
  }, [pinElementToBottom]);

  function handleTranscriptScroll() {
    const el = transcriptRef.current;
    if (!el) return;
    const distanceFromBottom = el.scrollHeight - el.scrollTop - el.clientHeight;
    if (isProgrammaticScrollRef.current) {
      if (
        distanceFromBottom <= 80 ||
        el.scrollTop === lastProgrammaticScrollTopRef.current
      ) {
        return;
      }
      isProgrammaticScrollRef.current = false;
      lastProgrammaticScrollTopRef.current = null;
    }
    const pinned = distanceFromBottom <= 80;
    isPinnedToBottomRef.current = pinned;
    setShowJumpToBottom(!pinned);
  }

  // Inline rename & snooze popover state
  const [renaming, setRenaming] = useState(false);
  const [renameDraft, setRenameDraft] = useState("");
  const [snoozeMenuOpen, setSnoozeMenuOpen] = useState(false);
  const [customSnoozeDraft, setCustomSnoozeDraft] = useState(() =>
    defaultCustomSnoozeInputValue(),
  );
  const [customSnoozeError, setCustomSnoozeError] = useState<string | null>(
    null,
  );
  const [actionError, setActionError] = useState<ChatActionError | null>(null);
  const [dismissedSendErrorIds, setDismissedSendErrorIds] = useState<
    ReadonlySet<number>
  >(() => new Set());
  // When the live stream gave up; null once it recovers or the owner dismisses it.
  const [streamErrorAt, setStreamErrorAt] = useState<string | null>(null);
  const renameInputRef = useRef<HTMLInputElement | null>(null);
  const snoozeWrapRef = useRef<HTMLDivElement | null>(null);
  const drawerRef = useRef<HTMLElement | null>(null);

  // Composer, slash command palette, compaction notice & sub-agent strip state
  // Unsent drafts per session, so leaving a chat and coming back keeps its text.
  const [draftsBySession, setDraftsBySession] = useState<
    Record<string, string>
  >({});
  const messageDraft = activeSessionId
    ? (draftsBySession[sendFlightKey(orgId ?? null, activeSessionId)] ?? "")
    : "";
  function setMessageDraft(next: string | ((prev: string) => string)) {
    if (!activeSessionId) return;
    const key = sendFlightKey(orgId ?? null, activeSessionId);
    setDraftsBySession((drafts) => ({
      ...drafts,
      [key]: typeof next === "function" ? next(drafts[key] ?? "") : next,
    }));
  }
  // The operator may have opened another chat, or edited the draft, since submitting.
  const clearSubmittedDraft = useCallback(
    (requestOrgId: string | null, sessionId: string, content: string) => {
      const key = sendFlightKey(requestOrgId, sessionId);
      setDraftsBySession((drafts) => {
        if (trimMessage(drafts[key] ?? "") !== content) return drafts;
        const { [key]: _submitted, ...rest } = drafts;
        return rest;
      });
    },
    [],
  );
  const composerTextareaRef = useRef<HTMLTextAreaElement | null>(null);
  const composerWrapRef = useRef<HTMLDivElement | null>(null);
  const [slashPaletteManualOpen, setSlashPaletteManualOpen] = useState(false);
  const [slashDismissedDraft, setSlashDismissedDraft] = useState<string | null>(
    null,
  );
  const [slashActiveIndex, setSlashActiveIndex] = useState(0);
  const [compactNotice, setCompactNotice] = useState<string | null>(null);
  const [subAgentsExpanded, setSubAgentsExpanded] = useState(false);
  const [inspectedId, setInspectedId] = useState<string | null>(null);
  // Per-session monotonic telemetry snapshots stamped ONLY by full `getChatSession` fetches
  // (and independent context-usage updates on `compactSessionMutation`), preserved across
  // session switches so cached revisits within `staleTime` retain their fold watermark.
  const [telemetrySnapshots, setTelemetrySnapshots] = useState<
    Record<
      string,
      {
        asOfSeq: number;
        contextUsageAsOfSeq: number;
        contextUsage: ChatContextUsage | null;
        subAgents: NonNullable<AgentChatSessionDetailResponse["sub_agents"]>;
      }
    >
  >({});

  // Page visibility state for auto mark-read gating
  const [isTabVisible, setIsTabVisible] = useState(() =>
    typeof document === "undefined"
      ? true
      : document.visibilityState === "visible",
  );

  // Live SSE streaming state per active session
  const [streamState, setStreamState] = useState<ChatStreamState>("closed");
  const [streamReconnectNonce, setStreamReconnectNonce] = useState(0);
  const [liveEvents, setLiveEvents] = useState<AgentChatEventItem[]>([]);
  const [hasInteractedWithSession, setHasInteractedWithSession] =
    useState(false);

  // Inline approval optimistic overlays & concurrent in-flight tracking
  const [localApprovalOverrides, setLocalApprovalOverrides] = useState<
    Record<string, { status: "approved" | "rejected"; reason?: string }>
  >({});
  const [resolvingCardIds, setResolvingCardIds] = useState<Set<string>>(
    () => new Set(),
  );
  const resolvingCardIdsRef = useRef<Set<string>>(new Set());
  const [approvalErrors, setApprovalErrors] = useState<Record<string, ReportedError>>(
    {},
  );

  // Session-scoped checkpoint diff & rollback state (prevents cross-session bleed)
  const [diffTarget, setDiffTarget] = useState<{
    sessionId: string;
    turnId: string;
  } | null>(null);
  const [rollbackConfirmTarget, setRollbackConfirmTarget] = useState<{
    sessionId: string;
    turnId: string;
  } | null>(null);
  const [rollbackNotice, setRollbackNotice] = useState<string | null>(null);

  // Refs for mount lifecycle, active scope/session targeting, SSE initial cursor, and timers
  const isMountedRef = useRef(true);
  const interactionEpochRef = useRef(0);
  const activeOrgIdRef = useRef<string | null>(orgId ?? null);
  activeOrgIdRef.current = orgId ?? null;
  const activeSessionIdRef = useRef<string | null>(null);
  activeSessionIdRef.current = activeSessionId;
  const streamStateRef = useRef<ChatStreamState>("closed");
  streamStateRef.current = streamState;
  const inFlightSendRef = useRef<Record<string, number>>({});
  const lastMarkedReadSeqRef = useRef<Record<string, number>>({});
  const pendingReadTimerRef = useRef<number | null>(null);
  const pendingReadTargetRef = useRef<{
    sessionId: string;
    seq: number;
    orgId?: string;
  } | null>(null);
  const terminalRetryTimersRef = useRef<number[]>([]);
  const fetchedEventsCursorRef = useRef<{
    sessionId: string;
    orgId: string | null;
    latestSeq: number;
  } | null>(null);
  const manualReconnectSinceSeqRef = useRef<{
    sessionId: string;
    orgId: string | null;
    sinceSeq: number;
  } | null>(null);

  const clearTerminalRetryTimers = useCallback(() => {
    for (const id of terminalRetryTimersRef.current) {
      window.clearTimeout(id);
    }
    terminalRetryTimersRef.current = [];
  }, []);

  const cancelPendingMarkRead = useCallback(() => {
    if (pendingReadTimerRef.current !== null) {
      window.clearTimeout(pendingReadTimerRef.current);
      pendingReadTimerRef.current = null;
    }
    pendingReadTargetRef.current = null;
  }, []);

  const flushPendingMarkRead = useCallback(() => {
    if (pendingReadTimerRef.current !== null) {
      window.clearTimeout(pendingReadTimerRef.current);
      pendingReadTimerRef.current = null;
    }
    const pending = pendingReadTargetRef.current;
    pendingReadTargetRef.current = null;
    if (!pending) return;

    const alreadyMarked = lastMarkedReadSeqRef.current[pending.sessionId] ?? 0;
    if (alreadyMarked >= pending.seq) return;
    lastMarkedReadSeqRef.current[pending.sessionId] = pending.seq;

    void api
      .markChatSessionRead(
        pending.sessionId,
        { read_seq: pending.seq },
        { orgId: pending.orgId },
      )
      .then((res) => {
        clearSessionEvent(res.session.id, {
          latestEventSeq: res.session.latest_event_seq ?? 0,
          lastReadSeq: res.session.last_read_seq ?? 0,
          updatedAt: res.session.updated_at,
        });
        patchQueriesData<AgentChatSessionDetailResponse>(
          queryClient,
          {
            queryKey: [
              "chat-session-detail",
              pending.sessionId,
              pending.orgId ?? null,
            ],
          },
          (prev) =>
            prev
              ? {
                  ...prev,
                  session: mergeSessionSummary(prev.session, res.session),
                }
              : prev,
        );
        // Monotonically patch cached session lists even after unmount so ShellLayout's nav badge stays fresh.
        patchQueriesData<ChatSessionListResponse>(
          queryClient,
          { queryKey: ["chat-sessions"] },
          (prev) =>
            prev
              ? {
                  ...prev,
                  sessions: prev.sessions.map((s) =>
                    s.id === res.session.id
                      ? mergeSessionSummary(s, res.session)
                      : s,
                  ),
                }
              : prev,
        );
      })
      .catch(() => {
        if (lastMarkedReadSeqRef.current[pending.sessionId] === pending.seq) {
          lastMarkedReadSeqRef.current[pending.sessionId] = alreadyMarked;
        }
      });
  }, [api, clearSessionEvent, queryClient]);

  useEffect(() => {
    isMountedRef.current = true;
    return () => {
      flushPendingMarkRead();
      clearTerminalRetryTimers();
      if (programmaticScrollRafRef.current !== null) {
        window.cancelAnimationFrame(programmaticScrollRafRef.current);
        programmaticScrollRafRef.current = null;
      }
      isProgrammaticScrollRef.current = false;
      isMountedRef.current = false;
      interactionEpochRef.current += 1;
    };
  }, [clearTerminalRetryTimers, flushPendingMarkRead]);

  // Track document visibility so hidden tabs never mark unread threads read.
  useEffect(() => {
    if (typeof document === "undefined") return;
    function onVisibilityChange() {
      setIsTabVisible(document.visibilityState === "visible");
    }
    document.addEventListener("visibilitychange", onVisibilityChange);
    return () =>
      document.removeEventListener("visibilitychange", onVisibilityChange);
  }, []);

  // Dismiss Snooze popover on outside pointerdown.
  useEffect(() => {
    if (!snoozeMenuOpen) return;
    function onPointerDown(event: PointerEvent) {
      if (
        snoozeWrapRef.current &&
        !snoozeWrapRef.current.contains(event.target as Node)
      ) {
        setSnoozeMenuOpen(false);
        setCustomSnoozeError(null);
      }
    }
    document.addEventListener("pointerdown", onPointerDown);
    return () => document.removeEventListener("pointerdown", onPointerDown);
  }, [snoozeMenuOpen]);

  function clearActionError(kind: ChatActionKind) {
    setActionError((prev) => (prev?.kind === kind ? null : prev));
  }

  // `keepStream` is for resets that leave the same session open. Its stream would report
  // neither its state nor its past events again.
  function resetSessionTransientState({ keepStream = false } = {}) {
    flushPendingMarkRead();
    clearTerminalRetryTimers();
    if (!keepStream) {
      setStreamState("closed");
      setStreamErrorAt(null);
      setLiveEvents([]);
      setLocalApprovalOverrides({});
      setApprovalErrors({});
    }
    setRenaming(false);
    setRenameDraft("");
    setSnoozeMenuOpen(false);
    setCustomSnoozeError(null);
    setActionError(null);
    setHasInteractedWithSession(false);
    setDiffTarget(null);
    setRollbackConfirmTarget(null);
    setRollbackNotice(null);
    setCompactNotice(null);
    setSlashPaletteManualOpen(false);
    setSlashDismissedDraft(null);
    setSlashActiveIndex(0);
    setSubAgentsExpanded(false);
    setInspectedId(null);
    setExpandedWorkGroups({});
  }

  // Auto-dismiss `Context compacted` confirmation banner after ~4.5s.
  useEffect(() => {
    if (!compactNotice) return;
    const timerId = window.setTimeout(() => {
      setCompactNotice(null);
    }, 4500);
    return () => window.clearTimeout(timerId);
  }, [compactNotice]);

  const listFilterAgentId =
    filterByDefaultAgent && defaultAgentId ? defaultAgentId : undefined;

  // Reset transient state whenever the panel's scope props change. StrictMode also runs this
  // without a change.
  const scopeKey = JSON.stringify([
    isControlled,
    orgId,
    scopeKind,
    productId,
    projectId,
    ticketId,
    listFilterAgentId,
    defaultAgentId,
    defaultPinned,
  ]);
  const prevScopeKeyRef = useRef(scopeKey);
  useEffect(() => {
    if (prevScopeKeyRef.current === scopeKey) return;
    prevScopeKeyRef.current = scopeKey;
    interactionEpochRef.current += 1;
    if (!isControlled) {
      setInternalSessionId(null);
    }
    setCreatingNew(false);
    setCreateError(null);
    setNewTitle("");
    setNewPinned(defaultPinned);
    setNewRepo("");
    setNewBaseRef("");
    setNewAutonomyOverride("");
    setNewAgentId(defaultAgentId ?? "");
    // If the session changes too, the effect below resets the stream.
    resetSessionTransientState({ keepStream: true });
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [scopeKey]);

  // Reset per-session transient view state when controlled session ID changes externally.
  const prevSessionIdRef = useRef<string | null>(activeSessionId);
  useEffect(() => {
    if (prevSessionIdRef.current !== activeSessionId) {
      prevSessionIdRef.current = activeSessionId;
      resetSessionTransientState();
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [activeSessionId]);

  const sessionsQueryKey = useMemo(
    () =>
      [
        "chat-sessions",
        {
          orgId: orgId ?? null,
          agentId: listFilterAgentId ?? null,
          scopeKind: scopeKind ?? null,
          productId: productId ?? null,
          projectId: projectId ?? null,
          ticketId: ticketId ?? null,
          includeArchived,
        },
      ] as const,
    [
      orgId,
      listFilterAgentId,
      scopeKind,
      productId,
      projectId,
      ticketId,
      includeArchived,
    ],
  );

  const sessionsQuery = useQuery({
    queryKey: sessionsQueryKey,
    queryFn: ({ signal }) =>
      api.listChatSessions(
        {
          org_id: orgId,
          agent_id: listFilterAgentId,
          scope_kind: scopeKind,
          product_id: productId,
          project_id: projectId,
          ticket_id: ticketId,
          include_archived: includeArchived,
        },
        signal,
      ),
    enabled: !hideSessionRail,
    staleTime: 10_000,
    retry: false,
  });

  const agentsQueryKey = useMemo(
    () =>
      orgId ? (["agents-teams", orgId] as const) : (["agents-teams"] as const),
    [orgId],
  );

  const agentsQuery = useQuery({
    queryKey: agentsQueryKey,
    queryFn: ({ signal }) => api.listAgentsAndTeams(orgId, signal),
    staleTime: 15_000,
    retry: false,
  });

  const needsLegacyProviderFallback =
    agentsQuery.isSuccess &&
    (agentsQuery.data?.agents ?? []).some(
      (a) => a.harness_auth_status === undefined,
    );

  const providersQuery = useQuery({
    queryKey: orgId ? ["providers", orgId] : ["providers"],
    queryFn: ({ signal }) => api.listProviders(orgId, signal),
    enabled: needsLegacyProviderFallback,
    staleTime: 10_000,
    retry: false,
  });

  const chatProvidersQuery = useQuery({
    queryKey: orgId ? ["chat-providers", orgId] : ["chat-providers"],
    queryFn: ({ signal }) => api.listChatProviders(orgId, signal),
    staleTime: 10_000,
    retry: false,
  });

  const skillsQuery = useQuery({
    queryKey: ["chat-skills", orgId ?? null, activeSessionId ?? null] as const,
    queryFn: ({ signal }) =>
      typeof api.listChatSkills === "function"
        ? api.listChatSkills({
            orgId,
            sessionId: activeSessionId ?? undefined,
            signal,
          })
        : Promise.resolve(FALLBACK_CHAT_SKILLS_CATALOG),
    staleTime: 60_000,
    retry: false,
  });

  const sessions = useMemo(
    () => sessionsQuery.data?.sessions ?? [],
    [sessionsQuery.data?.sessions],
  );
  const agents = useMemo(
    () => agentsQuery.data?.agents ?? [],
    [agentsQuery.data?.agents],
  );
  const scopedAgents = useMemo(
    () =>
      listFilterAgentId
        ? agents.filter((a) => a.id === listFilterAgentId)
        : agents,
    [agents, listFilterAgentId],
  );
  const selectableAgents = useMemo(
    () => scopedAgents.filter((a) => a.status !== "disabled"),
    [scopedAgents],
  );

  const providersByRuntime = useMemo(
    () =>
      new Map(
        (providersQuery.data?.providers ?? []).map((p) => [p.runtime_kind, p]),
      ),
    [providersQuery.data?.providers],
  );
  const chatProvidersByRuntime = useMemo(
    () =>
      new Map(
        (chatProvidersQuery.data?.providers ?? []).map((p) => [
          p.runtime_kind,
          p,
        ]),
      ),
    [chatProvidersQuery.data?.providers],
  );

  // Keep default agent selection synchronized as agents load.
  useEffect(() => {
    if (selectableAgents.length === 0) {
      if (newAgentId !== "") {
        setNewAgentId("");
      }
      return;
    }
    if (
      newAgentId &&
      selectableAgents.some((agent) => agent.id === newAgentId)
    ) {
      return;
    }
    if (
      defaultAgentId &&
      selectableAgents.some((agent) => agent.id === defaultAgentId)
    ) {
      setNewAgentId(defaultAgentId);
      return;
    }
    const firstSelectable = selectableAgents[0];
    if (firstSelectable) {
      setNewAgentId(firstSelectable.id);
    }
  }, [defaultAgentId, newAgentId, selectableAgents]);

  // Auto-select the top session when uncontrolled and sessions load.
  useEffect(() => {
    if (isControlled || hideSessionRail || creatingNew) {
      return;
    }
    if (
      activeSessionId !== null &&
      sessions.some((session) => session.id === activeSessionId)
    ) {
      return;
    }
    if (sessionsQuery.isFetching) {
      return;
    }
    const firstSession = sessions[0];
    if (firstSession) {
      if (activeSessionId !== firstSession.id) {
        resetSessionTransientState();
        setInternalSessionId(firstSession.id);
      }
    } else if (activeSessionId !== null && !sessionsQuery.isLoading) {
      resetSessionTransientState();
      setInternalSessionId(null);
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [
    activeSessionId,
    creatingNew,
    hideSessionRail,
    isControlled,
    sessions,
    sessionsQuery.isFetching,
    sessionsQuery.isLoading,
  ]);

  const detailQueryKey = useMemo(
    () => ["chat-session-detail", activeSessionId, orgId ?? null] as const,
    [activeSessionId, orgId],
  );

  const detailQuery = useQuery({
    queryKey: detailQueryKey,
    queryFn: async ({ signal }) => {
      const targetSessionId = activeSessionId!;
      const targetOrgKey = orgId ?? null;
      const res = await api.getChatSession(targetSessionId, {
        orgId,
        limit: INITIAL_CHAT_HISTORY_PAGE_SIZE,
        signal,
      });
      if (!signal?.aborted && isMountedRef.current) {
        const fetchedSeq = res.session.latest_event_seq ?? 0;
        const key = `${targetOrgKey ?? ""}:${res.session.id}`;
        setTelemetrySnapshots((prevMap) => {
          const prev = prevMap[key];
          const updateMain = !prev || fetchedSeq >= prev.asOfSeq;
          const updateContext = !prev || fetchedSeq >= prev.contextUsageAsOfSeq;
          return {
            ...prevMap,
            [key]: {
              asOfSeq: updateMain ? fetchedSeq : prev.asOfSeq,
              subAgents: updateMain ? (res.sub_agents ?? []) : prev.subAgents,
              contextUsageAsOfSeq: updateContext
                ? fetchedSeq
                : prev.contextUsageAsOfSeq,
              contextUsage: updateContext
                ? (res.context_usage ?? null)
                : prev.contextUsage,
            },
          };
        });
      }
      return res;
    },
    enabled: Boolean(activeSessionId),
    staleTime: 5_000,
    retry: false,
  });

  const turnsQueryKey = useMemo(
    () => ["chat-turns", activeSessionId, orgId ?? null] as const,
    [activeSessionId, orgId],
  );

  const turnsQuery = useQuery({
    queryKey: turnsQueryKey,
    queryFn: ({ signal }) =>
      api.listChatTurns(activeSessionId!, {
        orgId,
        limit: INITIAL_CHAT_HISTORY_PAGE_SIZE,
        signal,
      }),
    enabled: Boolean(activeSessionId),
    staleTime: 5_000,
    retry: false,
  });

  const eventsQueryKey = useMemo(
    () => ["chat-events", activeSessionId, orgId ?? null] as const,
    [activeSessionId, orgId],
  );

  const eventsQuery = useQuery({
    queryKey: eventsQueryKey,
    queryFn: ({ signal }) =>
      api.listChatEvents(
        activeSessionId!,
        { orgId, excludeDeltas: true },
        signal,
      ),
    enabled: Boolean(activeSessionId),
    staleTime: 5_000,
    retry: false,
  });

  const activeDiffTurnId =
    diffTarget && diffTarget.sessionId === activeSessionId
      ? diffTarget.turnId
      : null;
  const activeRollbackConfirmTurnId =
    rollbackConfirmTarget && rollbackConfirmTarget.sessionId === activeSessionId
      ? rollbackConfirmTarget.turnId
      : null;

  const diffQuery = useQuery({
    queryKey: [
      "chat-turn-diff",
      activeSessionId,
      activeDiffTurnId,
      orgId ?? null,
    ] as const,
    queryFn: ({ signal }) =>
      api.getChatTurnDiff(activeSessionId!, activeDiffTurnId!, orgId, signal),
    enabled: Boolean(activeSessionId && activeDiffTurnId),
    staleTime: 30_000,
    retry: false,
  });

  const activeSession: AgentChatSessionSummary | null =
    detailQuery.data?.session.id === activeSessionId
      ? detailQuery.data.session
      : (sessions.find((s) => s.id === activeSessionId) ?? null);

  // Fold fetched latest-window messages into the monotonic session map so refetches
  // overwrite fresher records by ID without dropping previously loaded middle/older pages.
  useEffect(() => {
    if (!activeSessionId || detailQuery.data?.session.id !== activeSessionId) {
      return;
    }
    const incoming = detailQuery.data.messages;
    if (incoming.length === 0) return;
    setLoadedMessagesById((prev) => {
      let changed = false;
      const next: Record<string, AgentChatMessageItem> = {};
      for (const [id, msg] of Object.entries(prev)) {
        if (msg.session_id === activeSessionId) {
          next[id] = msg;
        } else {
          changed = true;
        }
      }
      for (const msg of incoming) {
        if (next[msg.id] !== msg) {
          next[msg.id] = msg;
          changed = true;
        }
      }
      return changed ? next : prev;
    });
  }, [activeSessionId, detailQuery.data]);

  useEffect(() => {
    if (!activeSessionId || turnsQuery.data?.session_id !== activeSessionId) {
      return;
    }
    const incoming = turnsQuery.data.turns;
    if (incoming.length === 0) return;
    setLoadedTurnsById((prev) => {
      let changed = false;
      const next: Record<string, AgentChatTurnItem> = {};
      for (const [id, turn] of Object.entries(prev)) {
        if (turn.session_id === activeSessionId) {
          next[id] = turn;
        } else {
          changed = true;
        }
      }
      for (const turn of incoming) {
        if (next[turn.id] !== turn) {
          next[turn.id] = turn;
          changed = true;
        }
      }
      return changed ? next : prev;
    });
  }, [activeSessionId, turnsQuery.data]);

  // Monotonic union of all loaded messages/turns for the active session, sorted chronologically.
  const messages: AgentChatMessageItem[] = useMemo(() => {
    const latestPage =
      detailQuery.data?.session.id === activeSessionId
        ? detailQuery.data.messages
        : [];
    const byId = new Map<string, AgentChatMessageItem>();
    for (const msg of Object.values(loadedMessagesById)) {
      if (msg.session_id === activeSessionId) {
        byId.set(msg.id, msg);
      }
    }
    for (const msg of latestPage) {
      byId.set(msg.id, msg);
    }
    return Array.from(byId.values()).sort((a, b) => a.seq - b.seq);
  }, [activeSessionId, detailQuery.data, loadedMessagesById]);

  const turns: AgentChatTurnItem[] = useMemo(() => {
    const latestPage =
      turnsQuery.data?.session_id === activeSessionId
        ? turnsQuery.data.turns
        : [];
    const byId = new Map<string, AgentChatTurnItem>();
    for (const turn of Object.values(loadedTurnsById)) {
      if (turn.session_id === activeSessionId) {
        byId.set(turn.id, turn);
      }
    }
    for (const turn of latestPage) {
      byId.set(turn.id, turn);
    }
    return Array.from(byId.values()).sort((a, b) => a.turn_seq - b.turn_seq);
  }, [activeSessionId, loadedTurnsById, turnsQuery.data]);

  useEffect(() => {
    loadedMessageIdsRef.current = new Set(messages.map((m) => m.id));
  }, [messages]);

  useEffect(() => {
    loadedTurnIdsRef.current = new Set(turns.map((t) => t.id));
  }, [turns]);

  const oldestMessageSeq = useMemo(() => {
    const firstLoadedSeq = messages[0]?.seq ?? null;
    if (olderMessagesOldestSeq !== null && firstLoadedSeq !== null) {
      return Math.min(olderMessagesOldestSeq, firstLoadedSeq);
    }
    if (olderMessagesOldestSeq !== null) {
      return olderMessagesOldestSeq;
    }
    if (firstLoadedSeq !== null) {
      return firstLoadedSeq;
    }
    return detailQuery.data?.session.id === activeSessionId
      ? (detailQuery.data.oldest_seq ?? null)
      : null;
  }, [activeSessionId, detailQuery.data, messages, olderMessagesOldestSeq]);

  const hasMoreMessages =
    olderMessagesHasMore !== null
      ? olderMessagesHasMore
      : oldestMessageSeq !== null && oldestMessageSeq <= 1
        ? false
        : Boolean(
            detailQuery.data?.session.id === activeSessionId &&
              detailQuery.data?.has_more,
          );

  const oldestTurnSeq = useMemo(() => {
    const firstLoadedTurnSeq = turns[0]?.turn_seq ?? null;
    if (olderTurnsOldestSeq !== null && firstLoadedTurnSeq !== null) {
      return Math.min(olderTurnsOldestSeq, firstLoadedTurnSeq);
    }
    if (olderTurnsOldestSeq !== null) {
      return olderTurnsOldestSeq;
    }
    if (firstLoadedTurnSeq !== null) {
      return firstLoadedTurnSeq;
    }
    return turnsQuery.data?.session_id === activeSessionId
      ? (turnsQuery.data.oldest_turn_seq ?? null)
      : null;
  }, [activeSessionId, olderTurnsOldestSeq, turns, turnsQuery.data]);

  const hasMoreTurns =
    olderTurnsHasMore !== null
      ? olderTurnsHasMore
      : oldestTurnSeq !== null && oldestTurnSeq <= 1
        ? false
        : Boolean(
            turnsQuery.data?.session_id === activeSessionId &&
              turnsQuery.data?.has_more,
          );

  const loadEarlierMessages = useCallback(async () => {
    const targetSessionId = activeSessionId;
    if (
      !targetSessionId ||
      loadingOlderRef.current ||
      !hasMoreMessages ||
      oldestMessageSeq === null ||
      oldestMessageSeq <= 1
    ) {
      return;
    }
    const requestOrgId = orgId;
    const epoch = olderLoadEpochRef.current;
    loadingOlderRef.current = true;
    setLoadingOlderMessages(true);
    setOlderLoadError(null);

    try {
      const messagesPromise = api.getChatSession(targetSessionId, {
        orgId: requestOrgId,
        limit: INITIAL_CHAT_HISTORY_PAGE_SIZE,
        beforeSeq: oldestMessageSeq,
      });
      const turnsPromise =
        hasMoreTurns && oldestTurnSeq !== null && oldestTurnSeq > 1
          ? api
              .listChatTurns(targetSessionId, {
                orgId: requestOrgId,
                limit: INITIAL_CHAT_HISTORY_PAGE_SIZE,
                beforeTurnSeq: oldestTurnSeq,
              })
              .catch(() => null)
          : Promise.resolve(null);

      const [detailRes, turnsRes] = await Promise.all([
        messagesPromise,
        turnsPromise,
      ]);

      if (
        !isMountedRef.current ||
        olderLoadEpochRef.current !== epoch ||
        activeSessionIdRef.current !== targetSessionId
      ) {
        return;
      }

      const hasUnseenOlderMessages = detailRes.messages.some(
        (msg) => !loadedMessageIdsRef.current.has(msg.id),
      );
      const hasUnseenOlderTurns = Boolean(
        turnsRes?.turns.some((turn) => !loadedTurnIdsRef.current.has(turn.id)),
      );

      if (hasUnseenOlderMessages || hasUnseenOlderTurns) {
        isPinnedToBottomRef.current = false;
        const el = transcriptRef.current;
        if (el) {
          pendingScrollRestoreRef.current = {
            prevScrollHeight: el.scrollHeight,
            prevScrollTop: el.scrollTop,
          };
          setScrollRestoreNonce((n) => n + 1);
        }
      }

      if (detailRes.messages.length > 0) {
        setLoadedMessagesById((prev) => {
          let changed = false;
          const next = { ...prev };
          for (const msg of detailRes.messages) {
            if (!next[msg.id]) {
              next[msg.id] = msg;
              changed = true;
            }
          }
          return changed ? next : prev;
        });
      }
      setOlderMessagesHasMore(
        Boolean(detailRes.has_more && detailRes.messages.length > 0),
      );
      setOlderMessagesOldestSeq(
        detailRes.oldest_seq ??
          detailRes.messages[0]?.seq ??
          oldestMessageSeq,
      );

      if (turnsRes) {
        if (turnsRes.turns.length > 0) {
          setLoadedTurnsById((prev) => {
            let changed = false;
            const next = { ...prev };
            for (const turn of turnsRes.turns) {
              if (!next[turn.id]) {
                next[turn.id] = turn;
                changed = true;
              }
            }
            return changed ? next : prev;
          });
        }
        setOlderTurnsHasMore(
          Boolean(turnsRes.has_more && turnsRes.turns.length > 0),
        );
        setOlderTurnsOldestSeq(
          turnsRes.oldest_turn_seq ??
            turnsRes.turns[0]?.turn_seq ??
            oldestTurnSeq,
        );
      }
    } catch (err) {
      if (
        isMountedRef.current &&
        olderLoadEpochRef.current === epoch &&
        activeSessionIdRef.current === targetSessionId
      ) {
        setOlderLoadError(
          err instanceof ApiError
            ? err.message
            : "Unable to load earlier messages.",
        );
      }
    } finally {
      if (olderLoadEpochRef.current === epoch) {
        loadingOlderRef.current = false;
        if (isMountedRef.current) {
          setLoadingOlderMessages(false);
        }
      }
    }
  }, [
    activeSessionId,
    api,
    hasMoreMessages,
    hasMoreTurns,
    oldestMessageSeq,
    oldestTurnSeq,
    orgId,
  ]);

  // Merge persisted initial events with live SSE events, deduplicated by seq.
  const mergedEvents = useMemo(() => {
    const bySeq = new Map<number, AgentChatEventItem>();
    if (eventsQuery.data?.session_id === activeSessionId) {
      for (const ev of eventsQuery.data.events) {
        bySeq.set(ev.seq, ev);
      }
    }
    for (const ev of liveEvents) {
      if (ev.session_id === activeSessionId) {
        bySeq.set(ev.seq, ev);
      }
    }
    return Array.from(bySeq.values()).sort((a, b) => a.seq - b.seq);
  }, [activeSessionId, eventsQuery.data, liveEvents]);

  // Keep the latest fetched event cursor synced in an effect (never mutating refs during render).
  useEffect(() => {
    if (activeSessionId && eventsQuery.data?.session_id === activeSessionId) {
      fetchedEventsCursorRef.current = {
        sessionId: activeSessionId,
        orgId: orgId ?? null,
        latestSeq: eventsQuery.data.latest_seq,
      };
    }
  }, [activeSessionId, eventsQuery.data, orgId]);

  const eventsReadyForSession = Boolean(
    activeSessionId &&
      eventsQuery.isFetched &&
      (eventsQuery.isError || eventsQuery.data?.session_id === activeSessionId),
  );

  // Live SSE subscription for active session with clean abort & reconnect replay.
  useEffect(() => {
    if (!activeSessionId || !eventsReadyForSession) {
      setStreamState("closed");
      setStreamErrorAt(null);
      return;
    }
    const targetSessionId = activeSessionId;
    const targetOrgKey = orgId ?? null;

    let initialSinceSeq = 0;
    const manualCursor = manualReconnectSinceSeqRef.current;
    if (
      manualCursor &&
      manualCursor.sessionId === targetSessionId &&
      manualCursor.orgId === targetOrgKey
    ) {
      initialSinceSeq = manualCursor.sinceSeq;
      manualReconnectSinceSeqRef.current = null;
    } else if (
      fetchedEventsCursorRef.current &&
      fetchedEventsCursorRef.current.sessionId === targetSessionId &&
      fetchedEventsCursorRef.current.orgId === targetOrgKey
    ) {
      initialSinceSeq = fetchedEventsCursorRef.current.latestSeq;
    } else {
      const cachedEvents = queryClient.getQueryData<ChatEventsListResponse>([
        "chat-events",
        targetSessionId,
        targetOrgKey,
      ]);
      if (cachedEvents?.session_id === targetSessionId) {
        initialSinceSeq = cachedEvents.latest_seq;
      }
    }

    const subscription = api.openChatSessionStream(targetSessionId, {
      orgId,
      sinceSeq: initialSinceSeq,
      onStateChange: (nextState) => {
        if (
          isMountedRef.current &&
          activeSessionIdRef.current === targetSessionId
        ) {
          setStreamState(nextState);
          setStreamErrorAt(
            nextState === "error" ? new Date().toISOString() : null,
          );
        }
      },
      onEvent: (event) => {
        if (
          !isMountedRef.current ||
          activeSessionIdRef.current !== targetSessionId
        ) {
          return;
        }
        setLiveEvents((prev) => {
          if (prev.some((existing) => existing.seq === event.seq)) {
            return prev;
          }
          return [...prev, event];
        });

        const kind = event.event_type;
        if (
          kind === "turn_completed" ||
          kind === "turn_interrupted" ||
          kind === "turn_failed"
        ) {
          const detailKey = [
            "chat-session-detail",
            targetSessionId,
            orgId ?? null,
          ] as const;
          const turnsKey = [
            "chat-turns",
            targetSessionId,
            orgId ?? null,
          ] as const;
          void queryClient.invalidateQueries({ queryKey: detailKey });
          void queryClient.invalidateQueries({ queryKey: turnsKey });
          void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });

          // Schedule short bounded retry invalidations in case `turn_completed` arrived
          // slightly before `complete_chat_turn` committed `agent_message_id`.
          clearTerminalRetryTimers();
          for (const delayMs of TERMINAL_REFETCH_RETRY_DELAYS_MS) {
            const timerId = window.setTimeout(() => {
              if (
                !isMountedRef.current ||
                activeSessionIdRef.current !== targetSessionId
              ) {
                return;
              }
              const cachedDetail =
                queryClient.getQueryData<AgentChatSessionDetailResponse>(
                  detailKey,
                );
              const cachedTurns =
                queryClient.getQueryData<ChatTurnListResponse>(turnsKey);
              const targetTurn = event.turn_id
                ? cachedTurns?.turns.find((t) => t.id === event.turn_id)
                : undefined;
              const alreadyPersisted = Boolean(
                targetTurn?.agent_message_id &&
                  cachedDetail?.messages.some(
                    (m) => m.id === targetTurn.agent_message_id,
                  ),
              );
              if (!alreadyPersisted) {
                void queryClient.invalidateQueries({ queryKey: detailKey });
                void queryClient.invalidateQueries({ queryKey: turnsKey });
              }
            }, delayMs);
            terminalRetryTimersRef.current.push(timerId);
          }
        } else if (
          kind === "checkpoint_created" ||
          kind === "checkpoint_rolled_back"
        ) {
          void queryClient.invalidateQueries({
            queryKey: ["chat-session-detail", targetSessionId, orgId ?? null],
          });
          void queryClient.invalidateQueries({
            queryKey: ["chat-turns", targetSessionId, orgId ?? null],
          });
          void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
        } else if (
          kind === "approval_requested" ||
          kind === "approval_resolved"
        ) {
          void queryClient.invalidateQueries({ queryKey: ["inbox"] });
          void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
          void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
        } else if (
          kind === "question_requested" ||
          kind === "question_answered" ||
          kind === "comms_room_closed"
        ) {
          for (const queryKey of [
            ["chat-session-detail", targetSessionId, orgId ?? null],
            ["chat-turns", targetSessionId, orgId ?? null],
            ["chat-sessions"],
            ["comms-rooms"],
            ["inbox"],
            ["dashboard"],
          ]) {
            void queryClient.invalidateQueries({ queryKey });
          }
        }
      },
    });

    return () => {
      subscription.close();
    };
  }, [
    activeSessionId,
    api,
    clearTerminalRetryTimers,
    eventsReadyForSession,
    orgId,
    queryClient,
    streamReconnectNonce,
  ]);

  const initialTelemetry = useMemo(() => {
    if (!activeSessionId) {
      return undefined;
    }
    const key = `${orgId ?? ""}:${activeSessionId}`;
    const snap = telemetrySnapshots[key];
    if (snap) {
      return {
        asOfSeq: snap.asOfSeq,
        contextUsageAsOfSeq: snap.contextUsageAsOfSeq,
        contextUsage: snap.contextUsage,
        subAgents: snap.subAgents,
      };
    }
    if (detailQuery.data?.session.id !== activeSessionId) {
      return undefined;
    }
    return {
      asOfSeq: 0,
      contextUsageAsOfSeq: 0,
      contextUsage: detailQuery.data.context_usage,
      subAgents: detailQuery.data.sub_agents,
    };
  }, [activeSessionId, detailQuery.data, orgId, telemetrySnapshots]);

  const runtimeState = useMemo(
    () => deriveChatRuntimeState(turns, mergedEvents, initialTelemetry),
    [turns, mergedEvents, initialTelemetry],
  );

  // Room questions are answered in /comms, so only this chat's own are shown.
  // The stream can report an answer before the refetched session shows it.
  const questions = useMemo(
    () =>
      detailQuery.data?.session.id === activeSessionId
        ? (detailQuery.data.questions ?? [])
            .filter((question) => question.source_kind !== "comms")
            .map((question) => {
              const liveStatus = runtimeState.questionStatuses.get(question.id);
              return question.status === "pending" &&
                liveStatus &&
                liveStatus !== "pending"
                ? { ...question, status: liveStatus }
                : question;
            })
        : [],
    [activeSessionId, detailQuery.data, runtimeState.questionStatuses],
  );
  const transcript = useMemo(
    () =>
      buildChatTranscript({
        messages,
        questions,
        closedRooms: runtimeState.commsRoomsClosed,
        hasOlderMessages: hasMoreMessages,
        linkedQuestionId,
      }),
    [
      hasMoreMessages,
      linkedQuestionId,
      messages,
      questions,
      runtimeState.commsRoomsClosed,
    ],
  );

  const inspectedAgent = runtimeState.subAgents.find((agent) => agent.id === inspectedId);
  const isTranscriptReady = Boolean(
    activeSession &&
      !detailQuery.isLoading &&
      detailQuery.data?.session.id === activeSession.id,
  );
  const activeTurn = runtimeState.activeTurn;
  const hasActiveTurn = activeTurn !== null;
  const draftBytes = useMemo(
    () => messageByteLength(messageDraft),
    [messageDraft],
  );
  const hasDraft = draftBytes > 0;
  const isDraftTooLong = draftBytes > MAX_MESSAGE_BYTES;

  // Coalesced auto mark-read: strictly gated on transcript ready, not creatingNew,
  // active (not archived/snoozed), and visible tab. Immediate on idle view; debounced
  // during live streaming so every delta_text token never triggers an HTTP request storm.
  const activeSessionLatestSeq = Math.max(
    activeSession?.latest_event_seq ?? 0,
    runtimeState.latestEventSeq,
  );
  const activeSessionUnread = activeSession
    ? getSessionUnreadCount(activeSession)
    : 0;
  const activeSessionLastReadSeq = activeSession?.last_read_seq ?? 0;
  const isSnoozed = activeSession ? isSessionSnoozed(activeSession) : false;

  useEffect(() => {
    if (
      !activeSession ||
      !isTranscriptReady ||
      creatingNew ||
      !isTabVisible ||
      (!autoMarkRead && !hasInteractedWithSession) ||
      activeSession.status !== "active" ||
      isSnoozed
    ) {
      cancelPendingMarkRead();
      return;
    }
    const targetSeq = Math.max(activeSessionLatestSeq, 0);
    const hasUnread =
      activeSessionUnread > 0 || targetSeq > activeSessionLastReadSeq;
    if (!hasUnread || targetSeq <= 0) {
      return;
    }
    const alreadyMarked = lastMarkedReadSeqRef.current[activeSession.id] ?? 0;
    if (alreadyMarked >= targetSeq) {
      return;
    }

    pendingReadTargetRef.current = {
      sessionId: activeSession.id,
      seq: targetSeq,
      orgId,
    };

    if (!hasActiveTurn) {
      flushPendingMarkRead();
      return;
    }

    if (pendingReadTimerRef.current === null) {
      pendingReadTimerRef.current = window.setTimeout(() => {
        pendingReadTimerRef.current = null;
        flushPendingMarkRead();
      }, MARK_READ_DEBOUNCE_MS);
    }
  }, [
    activeSession,
    activeSessionLastReadSeq,
    activeSessionLatestSeq,
    activeSessionUnread,
    autoMarkRead,
    cancelPendingMarkRead,
    creatingNew,
    flushPendingMarkRead,
    hasActiveTurn,
    hasInteractedWithSession,
    isSnoozed,
    isTabVisible,
    isTranscriptReady,
    orgId,
  ]);

  // Escape-key handling for diff drawer -> rollback confirm -> snooze menu -> rename -> new chat -> drawer close.
  useEffect(() => {
    function handleKeyDown(event: KeyboardEvent) {
      if (event.key !== "Escape" || event.defaultPrevented) {
        return;
      }
      const hasBlockingModal = Array.from(
        document.querySelectorAll('[role="dialog"][aria-modal="true"]'),
      ).some((el) => el !== drawerRef.current);
      if (hasBlockingModal) {
        return;
      }
      if (activeDiffTurnId) {
        event.preventDefault();
        setDiffTarget(null);
        return;
      }
      if (activeRollbackConfirmTurnId) {
        event.preventDefault();
        setRollbackConfirmTarget(null);
        return;
      }
      if (snoozeMenuOpen) {
        event.preventDefault();
        setSnoozeMenuOpen(false);
        setCustomSnoozeError(null);
        return;
      }
      if (
        slashPaletteManualOpen ||
        (/(?:^|\s)\/[a-zA-Z0-9_.:-]*$/.test(messageDraft) &&
          slashDismissedDraft !== messageDraft)
      ) {
        event.preventDefault();
        setSlashPaletteManualOpen(false);
        setSlashDismissedDraft(messageDraft);
        return;
      }
      if (renaming) {
        event.preventDefault();
        setRenaming(false);
        setRenameDraft("");
        clearActionError("rename");
        return;
      }
      if (creatingNew) {
        event.preventDefault();
        setCreatingNew(false);
        setCreateError(null);
        return;
      }
      if (variant === "drawer" && onClose) {
        event.preventDefault();
        onClose();
      }
    }
    window.addEventListener("keydown", handleKeyDown);
    return () => window.removeEventListener("keydown", handleKeyDown);
  }, [
    activeDiffTurnId,
    activeRollbackConfirmTurnId,
    creatingNew,
    messageDraft,
    onClose,
    renaming,
    slashDismissedDraft,
    slashPaletteManualOpen,
    snoozeMenuOpen,
    variant,
  ]);

  function selectSession(sessionId: string) {
    // The open session has nothing to reset, only perhaps a new chat form to step back from.
    const isOpen = sessionId === activeSessionId;
    if (!isOpen || creatingNew) {
      interactionEpochRef.current += 1;
      setCreatingNew(false);
    }
    if (!isOpen) {
      resetSessionTransientState();
    }
    setActiveSessionId(sessionId);
  }

  function openNewChatForm() {
    if (onOpenNewChat) {
      onOpenNewChat();
      return;
    }
    interactionEpochRef.current += 1;
    setRenaming(false);
    setCreateError(null);
    setNewTitle("");
    setNewPinned(defaultPinned);
    setNewRepo("");
    setNewBaseRef("");
    setNewAutonomyOverride("");
    if (
      defaultAgentId &&
      selectableAgents.some((a) => a.id === defaultAgentId)
    ) {
      setNewAgentId(defaultAgentId);
    } else if (
      (!newAgentId || !selectableAgents.some((a) => a.id === newAgentId)) &&
      selectableAgents[0]
    ) {
      setNewAgentId(selectableAgents[0].id);
    } else if (selectableAgents.length === 0) {
      setNewAgentId("");
    }
    setCreatingNew(true);
  }

  const createSessionMutation = useMutation({
    mutationFn: (payload: {
      epoch: number;
      requestOrgId: string | null;
      agent_id: string;
      title?: string;
      pinned: boolean;
      repository?: string;
      base_ref?: string;
      autonomy_override?: ChatAutonomyMode;
    }) =>
      api.createChatSession({
        org_id:
          payload.requestOrgId ??
          sessionsQuery.data?.org_id ??
          agentsQuery.data?.org_id,
        agent_id: payload.agent_id,
        scope_kind: scopeKind ?? "workspace",
        product_id:
          scopeKind && scopeKind !== "workspace" ? productId : undefined,
        project_id:
          scopeKind === "project" || scopeKind === "ticket"
            ? projectId
            : undefined,
        ticket_id: scopeKind === "ticket" ? ticketId : undefined,
        title: payload.title,
        pinned: payload.pinned,
        repository: payload.repository,
        base_ref: payload.base_ref,
        autonomy_override: payload.autonomy_override,
      }),
    onSuccess: (created, variables) => {
      queryClient.setQueryData<AgentChatSessionDetailResponse>(
        ["chat-session-detail", created.session.id, variables.requestOrgId],
        created,
      );
      const matchesCurrentList =
        interactionEpochRef.current === variables.epoch &&
        (!orgId || created.session.org_id === orgId) &&
        (!listFilterAgentId ||
          created.session.agent_id === listFilterAgentId) &&
        (!scopeKind || created.session.scope_kind === scopeKind) &&
        (!productId || created.session.product_id === productId) &&
        (!projectId || created.session.project_id === projectId) &&
        (!ticketId || created.session.ticket_id === ticketId) &&
        (includeArchived || created.session.status === "active");
      if (matchesCurrentList && !hideSessionRail) {
        // Starts a list that has not loaded with the new chat. One that has is only patched.
        queryClient.setQueryData<ChatSessionListResponse>(
          sessionsQueryKey,
          (prev) =>
            prev
              ? undefined
              : {
                  org_id: created.session.org_id,
                  sessions: [created.session],
                },
        );
        patchQueriesData<ChatSessionListResponse>(
          queryClient,
          { queryKey: sessionsQueryKey, exact: true },
          (prev) =>
            prev
              ? {
                  ...prev,
                  org_id: prev.org_id ?? created.session.org_id,
                  sessions: [
                    created.session,
                    ...prev.sessions.filter((s) => s.id !== created.session.id),
                  ].sort(compareChatSessions),
                }
              : prev,
        );
      }
      void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
      if (interactionEpochRef.current !== variables.epoch) {
        return;
      }
      setCreateError(null);
      setCreatingNew(false);
      setNewTitle("");
      setNewRepo("");
      setNewBaseRef("");
      setNewAutonomyOverride("");
      resetSessionTransientState();
      setActiveSessionId(created.session.id);
      setInternalFocusRequest((prev) => ({
        sessionId: created.session.id,
        seq: (prev?.seq ?? 0) + 1,
      }));
    },
    onError: (err, variables) => {
      if (interactionEpochRef.current !== variables.epoch) {
        return;
      }
      setCreateError(
        err instanceof ApiError
          ? err.message
          : "Failed to create agent chat session.",
      );
    },
  });

  function retryUpdate(variables: UpdateSessionVariables): void {
    updateSessionMutation.mutate({
      ...variables,
      epoch: interactionEpochRef.current,
    });
  }
  function retryInterrupt(variables: TurnActionVariables): void {
    interruptTurnMutation.mutate(variables);
  }
  function retrySteer(
    variables: TurnActionVariables & { content: string },
  ): void {
    steerTurnMutation.mutate(variables);
  }
  function retryCompact(variables: Omit<TurnActionVariables, "turnId">): void {
    compactSessionMutation.mutate(variables);
  }

  const updateSessionMutation = useMutation({
    onMutate: (variables: UpdateSessionVariables) =>
      clearActionError(updateActionKind(variables)),
    mutationFn: (payload: UpdateSessionVariables) =>
      api.updateChatSession(
        payload.sessionId,
        {
          title: payload.title,
          pinned: payload.pinned,
          status: payload.status,
          snoozed_until: payload.snoozed_until,
          clear_snoozed_until: payload.clear_snoozed_until,
          needs_attention: payload.needs_attention,
        },
        { orgId: payload.requestOrgId ?? undefined },
      ),
    onSuccess: (updated, variables) => {
      clearSessionEvent(updated.id, {
        latestEventSeq: updated.latest_event_seq ?? 0,
        lastReadSeq: updated.last_read_seq ?? 0,
        updatedAt: updated.updated_at,
      });
      patchQueriesData<AgentChatSessionDetailResponse>(
        queryClient,
        {
          queryKey: [
            "chat-session-detail",
            updated.id,
            variables.requestOrgId,
          ],
        },
        (prev) =>
          prev
            ? {
                ...prev,
                session: mergeSessionSummary(prev.session, updated),
              }
            : prev,
      );
      patchQueriesData<ChatSessionListResponse>(
        queryClient,
        { queryKey: ["chat-sessions"] },
        (prev) =>
          prev
            ? {
                ...prev,
                sessions: prev.sessions.map((s) =>
                  s.id === updated.id ? mergeSessionSummary(s, updated) : s,
                ),
              }
            : prev,
      );
      void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
      if (
        !isMountedRef.current ||
        interactionEpochRef.current !== variables.epoch ||
        activeSessionIdRef.current !== variables.sessionId
      ) {
        return;
      }
      setSnoozeMenuOpen(false);
      setCustomSnoozeError(null);
      if (variables.title !== undefined) {
        setRenaming(false);
        setRenameDraft("");
      }
    },
    onError: (err, variables) => {
      if (
        !isMountedRef.current ||
        interactionEpochRef.current !== variables.epoch ||
        activeSessionIdRef.current !== variables.sessionId
      ) {
        return;
      }
      setActionError({
        ...reportError(err, "Failed to update chat session."),
        kind: updateActionKind(variables),
        retry: () => retryUpdate(variables),
      });
    },
  });

  const createTurnMutation = useMutation({
    mutationKey: SEND_CHAT_TURN_MUTATION_KEY,
    mutationFn: (payload: {
      requestOrgId: string | null;
      sessionId: string;
      content: string;
      baselineSeq: number;
    }) =>
      api.createChatTurn(
        payload.sessionId,
        { content: payload.content, mode: "send" },
        { orgId: payload.requestOrgId ?? undefined },
      ),
    onSuccess: async (res, variables) => {
      const detailKey = [
        "chat-session-detail",
        variables.sessionId,
        variables.requestOrgId,
      ] as const;
      const turnsKey = [
        "chat-turns",
        variables.sessionId,
        variables.requestOrgId,
      ] as const;
      await queryClient.cancelQueries({ queryKey: detailKey });
      // Starts a chat that has not loaded with what was sent. One that has is only patched.
      queryClient.setQueryData<AgentChatSessionDetailResponse>(
        detailKey,
        (prev) =>
          prev
            ? undefined
            : { session: res.session, messages: [res.owner_message] },
      );
      patchQueriesData<AgentChatSessionDetailResponse>(
        queryClient,
        { queryKey: detailKey, exact: true },
        (prev) => {
          if (!prev) return prev;
          const byId = new Map(prev.messages.map((m) => [m.id, m]));
          byId.set(res.owner_message.id, res.owner_message);
          return {
            ...prev,
            session: mergeSessionSummary(prev.session, res.session),
            messages: Array.from(byId.values()).sort((a, b) => a.seq - b.seq),
          };
        },
      );
      queryClient.setQueryData<ChatTurnListResponse>(turnsKey, (prev) =>
        prev
          ? undefined
          : { session_id: variables.sessionId, turns: [res.turn] },
      );
      patchQueriesData<ChatTurnListResponse>(
        queryClient,
        { queryKey: turnsKey, exact: true },
        (prev) => {
          if (!prev) return prev;
          const byId = new Map(prev.turns.map((t) => [t.id, t]));
          byId.set(res.turn.id, res.turn);
          return {
            ...prev,
            turns: Array.from(byId.values()).sort(
              (a, b) => a.turn_seq - b.turn_seq,
            ),
          };
        },
      );
      void queryClient.invalidateQueries({ queryKey: detailKey });
      void queryClient.invalidateQueries({ queryKey: turnsKey });
      void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
    },
    onError: (_err, variables) => {
      const sendKey = sendFlightKey(variables.requestOrgId, variables.sessionId);
      const otherSendsInFlight = (inFlightSendRef.current[sendKey] ?? 0) > 1;
      const cachedTurns = queryClient.getQueryData<ChatTurnListResponse>([
        "chat-turns",
        variables.sessionId,
        variables.requestOrgId,
      ]);
      const hasCachedActiveTurn = Boolean(
        cachedTurns?.turns.some(
          (t) => t.status === "queued" || t.status === "running",
        ),
      );
      if (!otherSendsInFlight && !hasCachedActiveTurn) {
        if (
          lastReportedRunningRef.current?.sessionId === variables.sessionId
        ) {
          lastReportedRunningRef.current = {
            sessionId: variables.sessionId,
            running: false,
          };
        }
        setSessionRunning(variables.sessionId, false);
        onSessionRunningChange?.(variables.sessionId, false);
      }
      void queryClient.invalidateQueries({
        queryKey: [
          "chat-session-detail",
          variables.sessionId,
          variables.requestOrgId,
        ],
      });
      void queryClient.invalidateQueries({
        queryKey: ["chat-turns", variables.sessionId, variables.requestOrgId],
      });
      void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
    },
    onSettled: (_data, _error, variables) => {
      const key = sendFlightKey(variables.requestOrgId, variables.sessionId);
      const nextCount = (inFlightSendRef.current[key] ?? 0) - 1;
      if (nextCount <= 0) {
        delete inFlightSendRef.current[key];
      } else {
        inFlightSendRef.current[key] = nextCount;
      }
    },
  });

  const interruptTurnMutation = useMutation({
    onMutate: () => clearActionError("interrupt"),
    mutationFn: (payload: TurnActionVariables) =>
      api.interruptChatTurn(
        payload.sessionId,
        payload.turnId,
        { reason: "Interrupted by operator" },
        { orgId: payload.requestOrgId ?? undefined },
      ),
    onSuccess: (res, variables) => {
      patchQueriesData<ChatTurnListResponse>(
        queryClient,
        {
          queryKey: ["chat-turns", variables.sessionId, variables.requestOrgId],
        },
        (prev) =>
          prev
            ? {
                ...prev,
                turns: prev.turns.map((t) =>
                  t.id === res.turn.id ? res.turn : t,
                ),
              }
            : prev,
      );
      void queryClient.invalidateQueries({
        queryKey: ["chat-turns", variables.sessionId, variables.requestOrgId],
      });
      void queryClient.invalidateQueries({
        queryKey: [
          "chat-session-detail",
          variables.sessionId,
          variables.requestOrgId,
        ],
      });
      void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
    },
    onError: (err, variables) => {
      if (
        !isMountedRef.current ||
        activeSessionIdRef.current !== variables.sessionId
      ) {
        return;
      }
      setActionError({
        ...reportError(err, "Unable to interrupt active turn."),
        kind: "interrupt",
        turnId: variables.turnId,
        retry: () => retryInterrupt(variables),
      });
    },
  });

  const steerTurnMutation = useMutation({
    onMutate: () => clearActionError("steer"),
    mutationFn: (payload: TurnActionVariables & { content: string }) =>
      api.steerChatTurn(
        payload.sessionId,
        payload.turnId,
        { content: payload.content },
        { orgId: payload.requestOrgId ?? undefined },
      ),
    onSuccess: (res, variables) => {
      patchQueriesData<AgentChatSessionDetailResponse>(
        queryClient,
        {
          queryKey: [
            "chat-session-detail",
            variables.sessionId,
            variables.requestOrgId,
          ],
        },
        (prev) => {
          if (!prev) return prev;
          const byId = new Map(prev.messages.map((m) => [m.id, m]));
          byId.set(res.owner_message.id, res.owner_message);
          return {
            ...prev,
            session: mergeSessionSummary(prev.session, res.session),
            messages: Array.from(byId.values()).sort((a, b) => a.seq - b.seq),
          };
        },
      );
      clearSubmittedDraft(
        variables.requestOrgId,
        variables.sessionId,
        variables.content,
      );
      void queryClient.invalidateQueries({
        queryKey: ["chat-turns", variables.sessionId, variables.requestOrgId],
      });
      void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
    },
    onError: (err, variables) => {
      if (
        !isMountedRef.current ||
        activeSessionIdRef.current !== variables.sessionId
      ) {
        return;
      }
      setActionError({
        ...reportError(err, "Unable to deliver steer instruction."),
        kind: "steer",
        turnId: variables.turnId,
        retry: () => retrySteer(variables),
      });
    },
  });

  const compactSessionMutation = useMutation({
    onMutate: () => clearActionError("compact"),
    mutationFn: (payload: Omit<TurnActionVariables, "turnId">) =>
      api.compactChatSession(payload.sessionId, {
        orgId: payload.requestOrgId ?? undefined,
      }),
    onSuccess: (res, variables) => {
      patchQueriesData<AgentChatSessionDetailResponse>(
        queryClient,
        {
          queryKey: [
            "chat-session-detail",
            variables.sessionId,
            variables.requestOrgId,
          ],
        },
        (prev) =>
          prev
            ? {
                ...prev,
                session: mergeSessionSummary(prev.session, res.session),
                context_usage: res.context_usage,
              }
            : prev,
      );
      patchQueriesData<ChatSessionListResponse>(
        queryClient,
        { queryKey: ["chat-sessions"] },
        (prev) =>
          prev
            ? {
                ...prev,
                sessions: prev.sessions.map((s) =>
                  s.id === res.session.id
                    ? mergeSessionSummary(s, res.session)
                    : s,
                ),
              }
            : prev,
      );
      if (isMountedRef.current) {
        const compactSeq = res.session.latest_event_seq ?? 0;
        const key = `${variables.requestOrgId ?? ""}:${variables.sessionId}`;
        const cachedDetail =
          queryClient.getQueryData<AgentChatSessionDetailResponse>([
            "chat-session-detail",
            variables.sessionId,
            variables.requestOrgId,
          ]);
        setTelemetrySnapshots((prevMap) => {
          const prev = prevMap[key];
          const updateContext = !prev || compactSeq >= prev.contextUsageAsOfSeq;
          return {
            ...prevMap,
            [key]: {
              asOfSeq: prev?.asOfSeq ?? 0,
              subAgents: prev?.subAgents ?? cachedDetail?.sub_agents ?? [],
              contextUsageAsOfSeq: updateContext
                ? compactSeq
                : prev.contextUsageAsOfSeq,
              contextUsage: updateContext
                ? res.context_usage
                : prev.contextUsage,
            },
          };
        });
        if (
          activeSessionIdRef.current === variables.sessionId &&
          activeOrgIdRef.current === variables.requestOrgId
        ) {
          const pct = Math.round(res.context_usage.percent_used);
          setCompactNotice(
            `Context compacted (${pct}% · ${formatCompactTokens(res.context_usage.used_tokens)} / ${formatCompactTokens(res.context_usage.max_tokens)}).`,
          );
        }
      }
      void queryClient.invalidateQueries({
        queryKey: [
          "chat-session-detail",
          variables.sessionId,
          variables.requestOrgId,
        ],
      });
      if (
        activeSessionIdRef.current !== variables.sessionId ||
        streamStateRef.current !== "open"
      ) {
        void queryClient.invalidateQueries({
          queryKey: ["chat-events", variables.sessionId, variables.requestOrgId],
        });
      }
    },
    onError: (err, variables) => {
      if (
        !isMountedRef.current ||
        activeSessionIdRef.current !== variables.sessionId
      ) {
        return;
      }
      setActionError({
        ...reportError(err, "Failed to compact conversation context."),
        kind: "compact",
        retry: () => retryCompact(variables),
      });
    },
  });

  const rollbackMutation = useMutation({
    onMutate: () => clearActionError("rollback"),
    mutationFn: (payload: TurnActionVariables) =>
      api.rollbackChatCheckpoint(payload.sessionId, payload.turnId, {
        orgId: payload.requestOrgId ?? undefined,
      }),
    onSuccess: (res, variables) => {
      if (
        isMountedRef.current &&
        activeSessionIdRef.current === variables.sessionId
      ) {
        setRollbackConfirmTarget(null);
        setDiffTarget(null);
        setRollbackNotice(
          `Restored checkpoint ${res.checkpoint_ref} (${res.restored_commit_sha.slice(0, 8)}).`,
        );
      }
      void queryClient.invalidateQueries({
        queryKey: [
          "chat-session-detail",
          variables.sessionId,
          variables.requestOrgId,
        ],
      });
      void queryClient.invalidateQueries({
        queryKey: ["chat-turns", variables.sessionId, variables.requestOrgId],
      });
      if (
        activeSessionIdRef.current !== variables.sessionId ||
        streamStateRef.current !== "open"
      ) {
        void queryClient.invalidateQueries({
          queryKey: ["chat-events", variables.sessionId, variables.requestOrgId],
        });
      }
      void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
    },
    onError: (err, variables) => {
      if (
        !isMountedRef.current ||
        activeSessionIdRef.current !== variables.sessionId
      ) {
        return;
      }
      setActionError({
        ...reportError(err, "Failed to roll back checkpoint."),
        kind: "rollback",
        turnId: variables.turnId,
      });
    },
  });

  // Clear sent draft on mutation success via MutationCache subscription.
  useEffect(() => {
    const cache = queryClient.getMutationCache();
    return cache.subscribe((event) => {
      if (
        event.type !== "updated" ||
        event.action.type !== "success" ||
        !isMountedRef.current
      ) {
        return;
      }
      const mutation = event.mutation;
      if (
        mutation.options.mutationKey?.[0] !== SEND_CHAT_TURN_MUTATION_KEY[0]
      ) {
        return;
      }
      const vars = mutation.state.variables as
        | { requestOrgId: string | null; sessionId: string; content: string }
        | undefined;
      if (!vars) return;
      clearSubmittedDraft(vars.requestOrgId, vars.sessionId, vars.content);
    });
  }, [clearSubmittedDraft, queryClient]);

  const sendMutations = useMutationState({
    filters: {
      mutationKey: SEND_CHAT_TURN_MUTATION_KEY,
    },
    select: (mutation) => {
      const vars = mutation.state.variables as
        | {
            requestOrgId: string | null;
            sessionId: string;
            content: string;
            baselineSeq: number;
          }
        | undefined;
      return {
        id: mutation.mutationId,
        status: mutation.state.status,
        error: mutation.state.error,
        submittedAt: mutation.state.submittedAt,
        content: vars?.content ?? "",
        flightKey: vars
          ? sendFlightKey(vars.requestOrgId, vars.sessionId)
          : null,
        baselineSeq: vars?.baselineSeq ?? 0,
      };
    },
  });

  const selectedNewAgent = useMemo(
    () => selectableAgents.find((agent) => agent.id === newAgentId) ?? null,
    [newAgentId, selectableAgents],
  );
  const selectedAgentIsEligible = selectedNewAgent !== null;
  const allowedStepDownOptions = useMemo(
    () =>
      allowedAutonomyStepDownOptions(
        selectedNewAgent?.chat_autonomy_mode,
        selectedNewAgent?.runtime,
      ),
    [selectedNewAgent?.chat_autonomy_mode, selectedNewAgent?.runtime],
  );

  function handleCreateSubmit(event: FormEvent) {
    event.preventDefault();
    if (isScopeArchived || createSessionMutation.isPending) {
      return;
    }
    if (!selectedAgentIsEligible) {
      setCreateError("Select an active attached agent to start a chat.");
      return;
    }
    setCreateError(null);
    const canAttachWorktreeInPanel = Boolean(
      scopeKind && scopeKind !== "workspace" && productId,
    );
    createSessionMutation.mutate({
      epoch: interactionEpochRef.current,
      requestOrgId: orgId ?? null,
      agent_id: newAgentId,
      title: newTitle.trim() || undefined,
      pinned: newPinned,
      repository: canAttachWorktreeInPanel
        ? newRepo.trim() || undefined
        : undefined,
      base_ref:
        canAttachWorktreeInPanel && newRepo.trim() && newBaseRef.trim()
          ? newBaseRef.trim()
          : undefined,
      autonomy_override: newAutonomyOverride || undefined,
    });
  }

  function handleRenameSubmit(event: FormEvent) {
    event.preventDefault();
    if (!activeSession || isScopeArchived || isUpdatePendingForActive) {
      return;
    }
    const trimmed = renameDraft.trim();
    if (!trimmed) {
      setActionError({
        ...reportError(null, "Chat title cannot be empty."),
        kind: "rename",
      });
      return;
    }
    updateSessionMutation.mutate({
      epoch: interactionEpochRef.current,
      requestOrgId: orgId ?? null,
      sessionId: activeSession.id,
      title: trimmed,
    });
  }

  async function handleResolveApproval(
    decisionCardId: string,
    approve: boolean,
    note?: string,
  ) {
    const targetSessionId = activeSessionIdRef.current;
    if (!targetSessionId || resolvingCardIdsRef.current.has(decisionCardId)) {
      return;
    }
    resolvingCardIdsRef.current.add(decisionCardId);
    setHasInteractedWithSession(true);
    setResolvingCardIds(new Set(resolvingCardIdsRef.current));
    setApprovalErrors((prev) => {
      const next = { ...prev };
      delete next[decisionCardId];
      return next;
    });
    try {
      await api.resolveChatApproval(
        targetSessionId,
        decisionCardId,
        {
          approve,
          note: approve ? undefined : note?.trim() || "Rejected from chat",
          org_id: orgId,
        },
        { orgId },
      );
      if (
        isMountedRef.current &&
        activeSessionIdRef.current === targetSessionId
      ) {
        setLocalApprovalOverrides((prev) => ({
          ...prev,
          [decisionCardId]: {
            status: approve ? "approved" : "rejected",
            reason: approve ? undefined : note?.trim() || "Rejected from chat",
          },
        }));
      }
      void queryClient.invalidateQueries({ queryKey: ["inbox"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
      void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
      void queryClient.invalidateQueries({
        queryKey: ["chat-session-detail", targetSessionId, orgId ?? null],
      });
      if (
        activeSessionIdRef.current !== targetSessionId ||
        streamStateRef.current !== "open"
      ) {
        void queryClient.invalidateQueries({
          queryKey: ["chat-events", targetSessionId, orgId ?? null],
        });
      }
      void queryClient.invalidateQueries({
        queryKey: ["chat-turns", targetSessionId, orgId ?? null],
      });
    } catch (err) {
      if (
        isMountedRef.current &&
        activeSessionIdRef.current === targetSessionId
      ) {
        setApprovalErrors((prev) => ({
          ...prev,
          [decisionCardId]: reportError(
            err,
            "Failed to resolve approval decision.",
          ),
        }));
      }
    } finally {
      resolvingCardIdsRef.current.delete(decisionCardId);
      if (isMountedRef.current) {
        setResolvingCardIds(new Set(resolvingCardIdsRef.current));
      }
    }
  }

  function dismissApprovalError(cardId: string) {
    setApprovalErrors(({ [cardId]: _dismissed, ...rest }) => rest);
  }

  const activeSendKey = activeSession
    ? sendFlightKey(orgId ?? null, activeSession.id)
    : null;
  const isClientSendPending =
    activeSendKey !== null &&
    sendMutations.some(
      (m) => m.status === "pending" && m.flightKey === activeSendKey,
    );

  // Scope mutation pending indicators strictly to the active session.
  const isUpdatePendingForActive = Boolean(
    updateSessionMutation.isPending &&
      updateSessionMutation.variables?.sessionId === activeSession?.id,
  );
  const isInterruptPendingForActive = Boolean(
    interruptTurnMutation.isPending &&
      interruptTurnMutation.variables?.sessionId === activeSession?.id,
  );
  const isSteerPendingForActive = Boolean(
    steerTurnMutation.isPending &&
      steerTurnMutation.variables?.sessionId === activeSession?.id,
  );
  const isRollbackPendingForActive = Boolean(
    rollbackMutation.isPending &&
      rollbackMutation.variables?.sessionId === activeSession?.id,
  );
  const isCompactPendingForActive = Boolean(
    compactSessionMutation.isPending &&
      compactSessionMutation.variables?.sessionId === activeSession?.id,
  );

  const latestActiveSendMutation =
    activeSendKey === null
      ? null
      : sendMutations.reduce<(typeof sendMutations)[number] | null>(
          (best, curr) => {
            if (curr.flightKey !== activeSendKey) {
              return best;
            }
            return !best || curr.id > best.id ? curr : best;
          },
          null,
        );
  const detailSessionId = detailQuery.data?.session.id ?? null;
  const lastTranscriptMessage = messages[messages.length - 1];
  const lastTranscriptMessageSeq = lastTranscriptMessage?.seq ?? 0;

  const isTurnBusy = isClientSendPending || hasActiveTurn;
  const isSessionActivelyRunning = Boolean(
    activeSessionId &&
      (isClientSendPending ||
        Boolean(
          activeTurn &&
            (activeTurn.status === "queued" || activeTurn.status === "running"),
        )),
  );

  // Reconcile active session running state against both GlobalChatStreamContext and
  // standalone `onSessionRunningChange` callers (outside `GlobalChatStreamContext.Provider`).
  // Only clear `running === false` once both turns and events have finished fetching for
  // the exact active session so switching onto a running thread never clears its spinner early.
  const contextSessionRunning = Boolean(
    activeSessionId && runningSessionIds[activeSessionId],
  );
  const lastReportedRunningRef = useRef<{
    sessionId: string;
    running: boolean;
  } | null>(null);
  useEffect(() => {
    if (!activeSessionId) {
      return;
    }
    const reportedRunningForActive = Boolean(
      lastReportedRunningRef.current &&
        lastReportedRunningRef.current.sessionId === activeSessionId &&
        lastReportedRunningRef.current.running,
    );
    if (isSessionActivelyRunning) {
      if (!contextSessionRunning || !reportedRunningForActive) {
        lastReportedRunningRef.current = {
          sessionId: activeSessionId,
          running: true,
        };
        setSessionRunning(activeSessionId, true);
        onSessionRunningChange?.(activeSessionId, true);
      }
      return;
    }
    const authoritativeIdleForActive =
      turnsQuery.isSuccess &&
      !turnsQuery.isFetching &&
      !eventsQuery.isFetching &&
      turnsQuery.data?.session_id === activeSessionId;
    if (
      authoritativeIdleForActive &&
      (contextSessionRunning || reportedRunningForActive)
    ) {
      lastReportedRunningRef.current = {
        sessionId: activeSessionId,
        running: false,
      };
      setSessionRunning(activeSessionId, false);
      onSessionRunningChange?.(activeSessionId, false);
    }
  }, [
    activeSessionId,
    contextSessionRunning,
    eventsQuery.isFetching,
    isSessionActivelyRunning,
    onSessionRunningChange,
    setSessionRunning,
    turnsQuery.data?.session_id,
    turnsQuery.isFetching,
    turnsQuery.isSuccess,
  ]);

  // Reset sticky-bottom scroll pinning and paginated older history on session or org change.
  useEffect(() => {
    olderLoadEpochRef.current += 1;
    loadingOlderRef.current = false;
    pendingScrollRestoreRef.current = null;
    loadedMessageIdsRef.current = new Set();
    loadedTurnIdsRef.current = new Set();
    isPinnedToBottomRef.current = true;
    lastScrolledSessionRef.current = null;
    setInitialScrollReady(false);
    setShowJumpToBottom(false);
    setLoadedMessagesById({});
    setOlderMessagesHasMore(null);
    setOlderMessagesOldestSeq(null);
    setLoadingOlderMessages(false);
    setOlderLoadError(null);
    setLoadedTurnsById({});
    setOlderTurnsHasMore(null);
    setOlderTurnsOldestSeq(null);
  }, [activeSessionId, orgId]);

  const hasRecoveredLatestSend = Boolean(
    latestActiveSendMutation &&
      latestActiveSendMutation.status === "error" &&
      isPotentiallyDetachedSendError(latestActiveSendMutation.error) &&
      detailSessionId === activeSession?.id &&
      messages.some(
        (m) =>
          m.role === "agent" &&
          m.seq >= latestActiveSendMutation.baselineSeq + 2,
      ),
  );
  const failedSend =
    activeSession !== null &&
    detailSessionId === activeSession.id &&
    latestActiveSendMutation?.status === "error" &&
    !hasRecoveredLatestSend &&
    !dismissedSendErrorIds.has(latestActiveSendMutation.id)
      ? latestActiveSendMutation
      : null;

  // Per-agent host & single-harness auth readiness for the active session.
  const activeSessionAgent = useMemo(
    () =>
      activeSession
        ? agents.find((a) => a.id === activeSession.agent_id)
        : undefined,
    [activeSession, agents],
  );
  const activeRuntimeProvider = activeSession
    ? providersByRuntime.get(activeSession.agent_runtime_kind)
    : undefined;
  const activeChatProvider = activeSession
    ? chatProvidersByRuntime.get(activeSession.agent_runtime_kind)
    : undefined;
  const activeAgentAuthStatus = activeSessionAgent?.harness_auth_status;
  const isActiveHostOffline = Boolean(
    activeSession &&
      (activeAgentAuthStatus === "host_offline" ||
        activeSessionAgent?.host_status === "offline"),
  );
  const useLegacyGlobalProviderFallback =
    agentsQuery.isSuccess &&
    activeSessionAgent !== undefined &&
    activeAgentAuthStatus === undefined;
  const isProviderDisconnected = Boolean(
    activeSession &&
      !isActiveHostOffline &&
      (activeAgentAuthStatus !== undefined
        ? activeAgentAuthStatus !== "connected"
        : useLegacyGlobalProviderFallback &&
          ((activeRuntimeProvider &&
            activeRuntimeProvider.status !== "connected") ||
            (activeChatProvider && !activeChatProvider.configured))),
  );
  const disconnectedProviderStatusText = useMemo(() => {
    if (activeAgentAuthStatus && activeAgentAuthStatus !== "connected") {
      return formatAgentAuthStatusLabel(activeAgentAuthStatus).toLowerCase();
    }
    if (
      activeRuntimeProvider &&
      activeRuntimeProvider.status !== "connected"
    ) {
      return formatProviderStatusLabel(
        activeRuntimeProvider.status,
      ).toLowerCase();
    }
    if (activeChatProvider && !activeChatProvider.configured) {
      return "not configured for chat";
    }
    return "not configured";
  }, [activeAgentAuthStatus, activeChatProvider, activeRuntimeProvider]);

  const supportsSteer = Boolean(
    activeChatProvider?.capabilities.supports_steer ??
      activeRuntimeProvider?.capabilities.supports_steer ??
      false,
  );
  const canSteerNow = Boolean(
    activeSession &&
      activeTurn &&
      activeTurn.status === "running" &&
      supportsSteer &&
      !isScopeArchived &&
      activeSession.status === "active" &&
      activeSession.agent_status !== "disabled",
  );

  const isSessionArchived = activeSession?.status === "archived";
  const sessionMeta = activeSession
    ? [
        activeSession.agent_name,
        formatRuntimeLabel(activeSession.agent_runtime_kind),
        activeSession.agent_model
          ? formatModelDisplayLabel(activeSession.agent_model)
          : null,
        activeSession.effective_autonomy_mode
          ? formatAutonomyModeLabel(activeSession.effective_autonomy_mode)
          : null,
        activeSession.repository
          ? `${activeSession.repository}${activeSession.base_ref ? `@${activeSession.base_ref}` : ""}`
          : null,
      ]
        .filter(Boolean)
        .join(" · ")
    : "";
  const isAgentDisabled = activeSession?.agent_status === "disabled";
  // Composer stays enabled during active turns so operator can queue follow-ups or steer,
  // but locks briefly while a synchronous send/steer HTTP call is in flight.
  const composerDisabled =
    !activeSession ||
    !isTranscriptReady ||
    isScopeArchived ||
    isSessionArchived ||
    isAgentDisabled ||
    isClientSendPending ||
    isSteerPendingForActive;

  // Auto-grow composer textarea smoothly between 68px and 220px.
  useEffect(() => {
    const el = composerTextareaRef.current;
    if (!el) return;
    el.style.height = "auto";
    if (el.scrollHeight > 0) {
      el.style.height = `${Math.min(Math.max(el.scrollHeight, 68), 220)}px`;
    }
  }, [activeSessionId, messageDraft]);

  // Focus the composer input immediately when a newly created chat opens.
  const pendingComposerFocusKey =
    focusComposerRequest &&
    activeSessionId === focusComposerRequest.sessionId
      ? `ext:${focusComposerRequest.seq}:${focusComposerRequest.sessionId}`
      : internalFocusRequest &&
          activeSessionId === internalFocusRequest.sessionId
        ? `int:${internalFocusRequest.seq}:${internalFocusRequest.sessionId}`
        : null;

  useEffect(() => {
    if (
      !pendingComposerFocusKey ||
      lastFocusedComposerKeyRef.current === pendingComposerFocusKey
    ) {
      return;
    }
    const el = composerTextareaRef.current;
    if (!el || el.disabled) {
      return;
    }
    lastFocusedComposerKeyRef.current = pendingComposerFocusKey;
    el.focus();
    const rafId = window.requestAnimationFrame(() => {
      if (
        composerTextareaRef.current &&
        !composerTextareaRef.current.disabled
      ) {
        composerTextareaRef.current.focus();
      }
    });
    return () => window.cancelAnimationFrame(rafId);
  }, [pendingComposerFocusKey, composerDisabled, activeSession?.id]);

  // Slash command & skills palette computation.
  const slashTriggerMatch = useMemo(() => {
    if (composerDisabled) return null;
    return /(?:^|\s)\/([a-zA-Z0-9_.:-]*)$/.exec(messageDraft);
  }, [composerDisabled, messageDraft]);

  const slashQuery = slashTriggerMatch ? slashTriggerMatch[1] ?? "" : "";
  const slashPaletteOpen =
    !composerDisabled &&
    (slashPaletteManualOpen ||
      (slashTriggerMatch !== null && slashDismissedDraft !== messageDraft));

  const slashCatalogEntries = useMemo<SlashPaletteEntry[]>(() => {
    const catalog = skillsQuery.data ?? FALLBACK_CHAT_SKILLS_CATALOG;
    const entries: SlashPaletteEntry[] = [];
    for (const cmd of catalog.commands) {
      entries.push({
        kind: "command",
        name: cmd.name,
        description: cmd.description,
        badge: "Command",
      });
    }
    for (const skill of catalog.skills) {
      entries.push({
        kind: "skill",
        name: skill.name,
        description: skill.description,
        badge: skill.source,
      });
    }
    return entries;
  }, [skillsQuery.data]);

  const filteredSlashEntries = useMemo(() => {
    const q = slashQuery.trim().toLowerCase();
    if (!q) return slashCatalogEntries;
    return slashCatalogEntries.filter(
      (entry) =>
        entry.name.toLowerCase().includes(q) ||
        entry.description.toLowerCase().includes(q),
    );
  }, [slashCatalogEntries, slashQuery]);

  // Reset active highlight when filter query changes or palette closes.
  useEffect(() => {
    setSlashActiveIndex(0);
  }, [slashQuery, slashPaletteOpen]);

  // Dismiss slash palette on outside pointerdown.
  useEffect(() => {
    if (!slashPaletteOpen) return;
    function onPointerDown(event: PointerEvent) {
      if (
        composerWrapRef.current &&
        !composerWrapRef.current.contains(event.target as Node)
      ) {
        setSlashPaletteManualOpen(false);
        setSlashDismissedDraft(messageDraft);
      }
    }
    document.addEventListener("pointerdown", onPointerDown);
    return () => document.removeEventListener("pointerdown", onPointerDown);
  }, [messageDraft, slashPaletteOpen]);

  const canCompactNow = Boolean(
    activeSession &&
      !isScopeArchived &&
      !isSessionArchived &&
      !isAgentDisabled &&
      !isTurnBusy &&
      !isCompactPendingForActive &&
      typeof api.compactChatSession === "function",
  );

  function triggerCompactSession() {
    if (!activeSession) return;
    if (isTurnBusy) {
      setActionError({
        ...reportError(
          null,
          "Wait for the active turn to finish before compacting context.",
        ),
        kind: "compact",
      });
      return;
    }
    if (!canCompactNow) return;
    setHasInteractedWithSession(true);
    setSlashPaletteManualOpen(false);
    setSlashDismissedDraft(null);
    compactSessionMutation.mutate({
      requestOrgId: orgId ?? null,
      sessionId: activeSession.id,
    });
  }

  function applySlashEntry(entry: SlashPaletteEntry) {
    if (entry.kind === "command" && entry.name === "compact") {
      setMessageDraft((prev) =>
        prev.replace(/(?:^|\s)\/[a-zA-Z0-9_.:-]*$/, "").trimStart(),
      );
      triggerCompactSession();
      composerTextareaRef.current?.focus();
      return;
    }
    if (entry.kind === "command" && entry.name === "skills") {
      setMessageDraft((prev) =>
        prev.replace(/(?:^|\s)\/[a-zA-Z0-9_.:-]*$/, "").trimStart(),
      );
      setSlashDismissedDraft(null);
      setSlashPaletteManualOpen(true);
      composerTextareaRef.current?.focus();
      return;
    }
    // Skill invocation: insert `/<skill-name> ` cleanly into composer and focus.
    setMessageDraft((prev) => {
      if (/(?:^|\s)\/[a-zA-Z0-9_.:-]*$/.test(prev)) {
        return prev.replace(/(^|\s)\/[a-zA-Z0-9_.:-]*$/, `$1/${entry.name} `);
      }
      const prefix = prev.length > 0 && !/\s$/.test(prev) ? `${prev} ` : prev;
      return `${prefix}/${entry.name} `;
    });
    setSlashPaletteManualOpen(false);
    setSlashDismissedDraft(null);
    composerTextareaRef.current?.focus();
  }

  function handleSendSubmit(event?: FormEvent) {
    event?.preventDefault();
    if (
      !activeSession ||
      !isTranscriptReady ||
      isClientSendPending ||
      isSteerPendingForActive
    ) {
      return;
    }
    const trimmed = trimMessage(messageDraft);
    if (!trimmed || isDraftTooLong) {
      return;
    }
    if (
      isScopeArchived ||
      activeSession.status === "archived" ||
      activeSession.agent_status === "disabled"
    ) {
      return;
    }
    if (trimmed === "/compact") {
      setMessageDraft("");
      triggerCompactSession();
      return;
    }
    if (trimmed === "/skills") {
      setMessageDraft("");
      setSlashDismissedDraft(null);
      setSlashPaletteManualOpen(true);
      composerTextareaRef.current?.focus();
      return;
    }
    sendMessage(trimmed);
  }

  function sendMessage(content: string) {
    if (!activeSession) return;
    const requestOrgId = orgId ?? null;
    const sendKey = sendFlightKey(requestOrgId, activeSession.id);
    if ((inFlightSendRef.current[sendKey] ?? 0) > 0) {
      return;
    }
    inFlightSendRef.current[sendKey] =
      (inFlightSendRef.current[sendKey] ?? 0) + 1;
    setHasInteractedWithSession(true);
    setSlashPaletteManualOpen(false);
    setSlashDismissedDraft(null);
    scrollTranscriptToBottom();
    createTurnMutation.mutate({
      requestOrgId,
      sessionId: activeSession.id,
      content,
      baselineSeq: lastTranscriptMessageSeq,
    });
  }

  function handleSteerClick() {
    if (!activeSession || !activeTurn || !canSteerNow) {
      return;
    }
    const trimmed = trimMessage(messageDraft);
    if (!trimmed || isDraftTooLong || isSteerPendingForActive) {
      return;
    }
    setHasInteractedWithSession(true);
    setSlashPaletteManualOpen(false);
    steerTurnMutation.mutate({
      requestOrgId: orgId ?? null,
      sessionId: activeSession.id,
      turnId: activeTurn.id,
      content: trimmed,
    });
  }

  function handleComposerKeyDown(event: ReactKeyboardEvent<HTMLTextAreaElement>) {
    if (slashPaletteOpen && filteredSlashEntries.length > 0) {
      if (event.key === "ArrowDown") {
        event.preventDefault();
        setSlashActiveIndex((idx) => (idx + 1) % filteredSlashEntries.length);
        return;
      }
      if (event.key === "ArrowUp") {
        event.preventDefault();
        setSlashActiveIndex(
          (idx) =>
            (idx - 1 + filteredSlashEntries.length) %
            filteredSlashEntries.length,
        );
        return;
      }
      if (event.key === "Tab" || (event.key === "Enter" && !event.shiftKey && !event.nativeEvent.isComposing)) {
        event.preventDefault();
        const chosen =
          filteredSlashEntries[slashActiveIndex] ?? filteredSlashEntries[0];
        if (chosen) {
          applySlashEntry(chosen);
        }
        return;
      }
    }
    if (event.key === "Escape" && slashPaletteOpen) {
      event.preventDefault();
      setSlashPaletteManualOpen(false);
      setSlashDismissedDraft(messageDraft);
      return;
    }
    if (
      event.key === "Enter" &&
      !event.shiftKey &&
      !event.nativeEvent.isComposing
    ) {
      event.preventDefault();
      handleSendSubmit(event);
    }
  }

  function applySnooze(preset: SnoozePreset) {
    if (!activeSession) return;
    setCustomSnoozeError(null);
    updateSessionMutation.mutate({
      epoch: interactionEpochRef.current,
      requestOrgId: orgId ?? null,
      sessionId: activeSession.id,
      snoozed_until: computeSnoozeUntilIso(preset),
    });
  }

  function applyCustomSnooze(event: FormEvent) {
    event.preventDefault();
    if (!activeSession) return;
    const parsed = parseCustomSnoozeIso(customSnoozeDraft);
    if (!parsed.ok) {
      setCustomSnoozeError(parsed.error);
      return;
    }
    setCustomSnoozeError(null);
    updateSessionMutation.mutate({
      epoch: interactionEpochRef.current,
      requestOrgId: orgId ?? null,
      sessionId: activeSession.id,
      snoozed_until: parsed.iso,
    });
  }

  function clearSnooze() {
    if (!activeSession) return;
    setCustomSnoozeError(null);
    updateSessionMutation.mutate({
      epoch: interactionEpochRef.current,
      requestOrgId: orgId ?? null,
      sessionId: activeSession.id,
      clear_snoozed_until: true,
    });
  }

  const resolvedHeading =
    heading ??
    (scopeKind === "product"
      ? `${productName ?? productId ?? "Product"} Chats`
      : "Agent Chat");
  const resolvedSubheading =
    subheading ??
    (scopeKind === "product"
      ? "Persistent, product-scoped conversations with attached roster agents."
      : "Direct persistent conversations with attached workspace agents.");

  // Map turns by agent_message_id and owner_message_id so checkpoints, tool calls,
  // and approval cards anchor chronologically inline with their producing turn.
  const turnByAgentMsgId = useMemo(() => {
    const map = new Map<string, AgentChatTurnItem>();
    for (const t of turns) {
      if (t.agent_message_id) {
        map.set(t.agent_message_id, t);
      }
    }
    return map;
  }, [turns]);

  const turnByOwnerMsgId = useMemo(() => {
    const map = new Map<string, AgentChatTurnItem>();
    for (const t of turns) {
      if (t.owner_message_id) {
        map.set(t.owner_message_id, t);
      }
    }
    return map;
  }, [turns]);

  const persistedMessageIds = useMemo(
    () => new Set(messages.map((m) => m.id)),
    [messages],
  );

  // Determine which persisted message ID anchors each turn's tool/approval cards:
  // prefer the turn's agent reply (rendered directly before the reply), otherwise
  // anchor directly after the turn's owner prompt while the turn is running/unpersisted.
  const turnCardAnchorByMsgId = useMemo(() => {
    const beforeAgent = new Map<string, string[]>();
    const afterOwner = new Map<string, string[]>();
    for (const t of turns) {
      if (t.agent_message_id && persistedMessageIds.has(t.agent_message_id)) {
        const list = beforeAgent.get(t.agent_message_id) ?? [];
        list.push(t.id);
        beforeAgent.set(t.agent_message_id, list);
      } else if (
        t.owner_message_id &&
        persistedMessageIds.has(t.owner_message_id)
      ) {
        const list = afterOwner.get(t.owner_message_id) ?? [];
        list.push(t.id);
        afterOwner.set(t.owner_message_id, list);
      }
    }
    return { beforeAgent, afterOwner };
  }, [persistedMessageIds, turns]);

  const toolCallsByTurnId = useMemo(() => {
    const map = new Map<string, ChatToolCallCardState[]>();
    for (const card of runtimeState.toolCalls) {
      if (!card.turnId) continue;
      const list = map.get(card.turnId) ?? [];
      list.push(card);
      map.set(card.turnId, list);
    }
    return map;
  }, [runtimeState.toolCalls]);

  const loadedTurnIds = useMemo(
    () => new Set(turns.map((t) => t.id)),
    [turns],
  );
  const liveSseTurnIds = useMemo(() => {
    const ids = new Set<string>();
    for (const ev of liveEvents) {
      if (ev.session_id === activeSessionId && ev.turn_id) {
        ids.add(ev.turn_id);
      }
    }
    return ids;
  }, [activeSessionId, liveEvents]);
  const activeAndQueuedTurnIds = useMemo(() => {
    const ids = new Set<string>();
    if (activeTurn) ids.add(activeTurn.id);
    for (const qt of runtimeState.queuedTurns) {
      ids.add(qt.id);
    }
    return ids;
  }, [activeTurn, runtimeState.queuedTurns]);

  const isTurnInVisibleWindow = useCallback(
    (turnId: string | undefined): boolean => {
      if (!turnId) return false;
      return (
        activeAndQueuedTurnIds.has(turnId) ||
        liveSseTurnIds.has(turnId) ||
        loadedTurnIds.has(turnId)
      );
    },
    [activeAndQueuedTurnIds, liveSseTurnIds, loadedTurnIds],
  );

  const turnsById = useMemo(
    () => new Map(turns.map((t) => [t.id, t])),
    [turns],
  );

  /**
   * Turns page in separately from messages, so a loaded turn can be older than every
   * loaded message. It waits for its own messages rather than show below newer ones.
   */
  const isTurnAwaitingHistory = useCallback(
    (turnId: string | undefined): boolean => {
      const turn = turnId ? turnsById.get(turnId) : undefined;
      const oldest = messages[0];
      if (!turn?.owner_message_id || !oldest || !hasMoreMessages) return false;
      return (
        !persistedMessageIds.has(turn.owner_message_id) &&
        !(
          turn.agent_message_id &&
          persistedMessageIds.has(turn.agent_message_id)
        ) &&
        Date.parse(turn.created_at) <= Date.parse(oldest.created_at)
      );
    },
    [hasMoreMessages, messages, persistedMessageIds, turnsById],
  );

  const reconciledTerminalBubbles = useMemo(() => {
    const items: TerminalBubble[] = [];

    for (const [turnId, status] of runtimeState.turnStatuses.entries()) {
      if (!isTerminalTurnStatus(status)) continue;
      if (!isTurnInVisibleWindow(turnId) || isTurnAwaitingHistory(turnId)) {
        continue;
      }
      const turnRecord = turnsById.get(turnId);
      if (
        turnRecord?.agent_message_id &&
        persistedMessageIds.has(turnRecord.agent_message_id)
      ) {
        continue;
      }
      const text =
        runtimeState.finalTextByTurn.get(turnId) ??
        runtimeState.streamingTextByTurn.get(turnId);
      const error = runtimeState.errorByTurn.get(turnId);
      // Without either, a turn that did not complete still shows that it ended, unless
      // its own message is on the way.
      if (
        !text &&
        !error &&
        (status === "completed" || turnRecord?.agent_message_id)
      ) {
        continue;
      }
      // Avoid duplicate fallback if a persisted agent message already has the identical final text.
      if (
        text &&
        !error &&
        messages.some((m) => m.role === "agent" && m.content === text)
      ) {
        continue;
      }
      items.push({
        turnId,
        status,
        text,
        error,
        endedAt: turnRecord?.completed_at ?? turnRecord?.created_at,
      });
    }
    return items;
  }, [
    isTurnAwaitingHistory,
    isTurnInVisibleWindow,
    messages,
    persistedMessageIds,
    runtimeState.errorByTurn,
    runtimeState.finalTextByTurn,
    runtimeState.streamingTextByTurn,
    runtimeState.turnStatuses,
    turnsById,
  ]);
  const terminalBubblesByTurnId = useMemo(
    () => new Map(reconciledTerminalBubbles.map((item) => [item.turnId, item])),
    [reconciledTerminalBubbles],
  );

  const renderedTerminalTurnIds = new Set<string>();
  const renderedCheckpointTurnIds = new Set<string>();
  const renderedToolCardKeys = new Set<string>();
  const renderedApprovalCardKeys = new Set<string>();

  const activeStreamingText = useMemo(() => {
    if (!activeTurn) return "";
    return runtimeState.streamingTextByTurn.get(activeTurn.id) ?? "";
  }, [activeTurn, runtimeState.streamingTextByTurn]);

  const effectiveApprovals = useMemo(
    () =>
      runtimeState.approvals.map((card) => {
        const override = card.decisionCardId
          ? localApprovalOverrides[card.decisionCardId]
          : undefined;
        if (override && card.status === "pending") {
          return {
            ...card,
            status: override.status,
            reason: override.reason ?? card.reason,
          };
        }
        return card;
      }),
    [localApprovalOverrides, runtimeState.approvals],
  );

  const approvalsByTurnId = useMemo(() => {
    const map = new Map<string, ChatApprovalCardState[]>();
    for (const card of effectiveApprovals) {
      if (!card.turnId) continue;
      const list = map.get(card.turnId) ?? [];
      list.push(card);
      map.set(card.turnId, list);
    }
    return map;
  }, [effectiveApprovals]);

  // Preserve visual scroll position (zero jump) when older history pages prepend at the top.
  useLayoutEffect(() => {
    const pending = pendingScrollRestoreRef.current;
    if (!pending) return;
    pendingScrollRestoreRef.current = null;
    const el = transcriptRef.current;
    if (!el) return;
    const delta = el.scrollHeight - pending.prevScrollHeight;
    el.scrollTop = pending.prevScrollTop + Math.max(0, delta);
  }, [scrollRestoreNonce]);

  // Jump to bottom on initial session load/switch and stay pinned during live updates
  // unless the operator manually scrolled up (> 80px from bottom).
  const transcriptToolCount = runtimeState.toolCalls.length;
  const transcriptApprovalCount = effectiveApprovals.length;
  const transcriptReconciledCount = reconciledTerminalBubbles.length;
  useEffect(() => {
    if (!activeSessionId || detailSessionId !== activeSessionId) {
      return;
    }
    const el = transcriptRef.current;
    if (!el) return;
    if (lastScrolledSessionRef.current !== activeSessionId) {
      isPinnedToBottomRef.current = true;
      lastScrolledSessionRef.current = activeSessionId;
      setShowJumpToBottom(false);
      setInitialScrollReady(true);
      pinElementToBottom(el);
      return;
    }
    if (pendingScrollRestoreRef.current) {
      return;
    }
    if (isPinnedToBottomRef.current) {
      pinElementToBottom(el);
    }
  }, [
    activeSessionId,
    activeStreamingText,
    detailSessionId,
    lastTranscriptMessageSeq,
    transcript.length,
    pinElementToBottom,
    transcriptApprovalCount,
    transcriptReconciledCount,
    transcriptToolCount,
  ]);

  // Bring a linked question into view once per link, overriding the jump to the bottom above.
  const scrolledQuestionRef = useRef<string | null>(null);
  useEffect(() => {
    if (!linkedQuestionId) {
      scrolledQuestionRef.current = null;
      return;
    }
    const linkKey = `${activeSessionId ?? ""}:${linkedQuestionId}`;
    if (!isTranscriptReady || scrolledQuestionRef.current === linkKey) return;
    const container = transcriptRef.current;
    const card = document.getElementById(questionElementId(linkedQuestionId));
    if (!container || !card) return;
    scrolledQuestionRef.current = linkKey;
    const cardRect = card.getBoundingClientRect();
    const spareHeight = container.clientHeight - cardRect.height;
    isPinnedToBottomRef.current = false;
    isProgrammaticScrollRef.current = true;
    // Center the card, or start at its top when it is taller than the transcript.
    container.scrollTop +=
      cardRect.top -
      container.getBoundingClientRect().top -
      Math.max(12, spareHeight / 2);
    lastProgrammaticScrollTopRef.current = container.scrollTop;
    setShowJumpToBottom(
      container.scrollHeight - container.scrollTop - container.clientHeight >
        80,
    );
    scheduleProgrammaticScrollReset();
  }, [
    activeSessionId,
    isTranscriptReady,
    linkedQuestionId,
    scheduleProgrammaticScrollReset,
    transcript,
  ]);

  // Keep pinned transcript anchored to bottom across viewport resizes (e.g. composer growth,
  // compactNotice mount/unmount) and async content growth (GFM tables, code, iframe previews).
  useEffect(() => {
    if (
      !activeSessionId ||
      detailSessionId !== activeSessionId ||
      typeof ResizeObserver !== "function"
    ) {
      return;
    }
    const container = transcriptRef.current;
    const content = transcriptContentRef.current;
    if (!container) return;

    const pinIfAtBottom = () => {
      if (!isPinnedToBottomRef.current || pendingScrollRestoreRef.current) {
        return;
      }
      pinElementToBottom(container);
    };

    const observer = new ResizeObserver(pinIfAtBottom);
    observer.observe(container);
    if (content) {
      observer.observe(content);
    }
    return () => {
      observer.disconnect();
      isProgrammaticScrollRef.current = false;
      lastProgrammaticScrollTopRef.current = null;
    };
  }, [activeSessionId, detailSessionId, pinElementToBottom]);

  // Pin smoothly when an active turn settles into a terminal message while pinned.
  useEffect(() => {
    const wasActive = prevHasActiveTurnRef.current;
    prevHasActiveTurnRef.current = hasActiveTurn;
    if (
      wasActive &&
      !hasActiveTurn &&
      isPinnedToBottomRef.current &&
      !pendingScrollRestoreRef.current
    ) {
      const el = transcriptRef.current;
      if (el) {
        pinElementToBottom(el);
        const rafId = window.requestAnimationFrame(() => {
          if (isPinnedToBottomRef.current && !pendingScrollRestoreRef.current) {
            pinElementToBottom(el);
          } else {
            isProgrammaticScrollRef.current = false;
            lastProgrammaticScrollTopRef.current = null;
          }
        });
        return () => {
          window.cancelAnimationFrame(rafId);
          isProgrammaticScrollRef.current = false;
          lastProgrammaticScrollTopRef.current = null;
        };
      }
    }
    return undefined;
  }, [hasActiveTurn, pinElementToBottom]);

  // Reverse-infinite scroll: observe top sentinel ONLY after initial jump-to-bottom completes
  // and pause automatic retries whenever a load error is active until the operator clicks retry.
  useEffect(() => {
    if (
      !initialScrollReady ||
      !hasMoreMessages ||
      loadingOlderMessages ||
      Boolean(olderLoadError) ||
      typeof IntersectionObserver !== "function"
    ) {
      return;
    }
    const root = transcriptRef.current;
    const sentinel = topHistorySentinelRef.current;
    if (!root || !sentinel) {
      return;
    }
    const observer = new IntersectionObserver(
      (entries) => {
        if (entries.some((entry) => entry.isIntersecting)) {
          void loadEarlierMessages();
        }
      },
      { root, rootMargin: "160px 0px 0px 0px" },
    );
    observer.observe(sentinel);
    return () => observer.disconnect();
  }, [
    hasMoreMessages,
    initialScrollReady,
    loadEarlierMessages,
    loadingOlderMessages,
    olderLoadError,
  ]);

  function handleManualReconnect() {
    if (!activeSessionId) return;
    const targetOrgKey = orgId ?? null;
    const baseSeq =
      fetchedEventsCursorRef.current?.sessionId === activeSessionId &&
      fetchedEventsCursorRef.current.orgId === targetOrgKey
        ? fetchedEventsCursorRef.current.latestSeq
        : 0;
    manualReconnectSinceSeqRef.current = {
      sessionId: activeSessionId,
      orgId: targetOrgKey,
      sinceSeq: Math.max(baseSeq, runtimeState.latestEventSeq),
    };
    setStreamReconnectNonce((n) => n + 1);
  }

  function renderToolWorkGroup(
    groupKey: string,
    tools: readonly ChatToolCallCardState[],
    turnId?: string,
  ) {
    if (tools.length === 0) return null;
    const turn = turnId ? turnsById.get(turnId) : undefined;
    const derivedStatus = turnId
      ? (runtimeState.turnStatuses.get(turnId) ?? turn?.status)
      : undefined;
    const isGroupActive =
      Boolean(turnId && activeTurn?.id === turnId) ||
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
    const isExpanded = Boolean(expandedWorkGroups[groupKey]);
    const summaryText = isGroupActive
      ? `Working · ${countLabel}${runningTool ? ` · ${runningTool.displayName}` : ""}`
      : `Worked${durationLabel ? ` for ${durationLabel}` : ""} · ${countLabel}`;

    return (
      <div
        key={`work-group-${groupKey}`}
        className={`chat-work-summary${isGroupActive ? " is-working" : ""}${failedTools.length > 0 ? " has-failed" : ""}`}
      >
        <button
          type="button"
          className="chat-work-summary-btn"
          aria-expanded={isExpanded}
          onClick={() =>
            setExpandedWorkGroups((prev) => ({
              ...prev,
              [groupKey]: !prev[groupKey],
            }))
          }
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
                sessionId={activeSession?.id}
              />
            ))}
          </div>
        ) : failedTools.length > 0 ? (
          <div className="chat-work-summary-cards">
            {failedTools.map((toolCard) => (
              <ToolCallCard
                key={toolCard.key}
                card={toolCard}
                sessionId={activeSession?.id}
              />
            ))}
          </div>
        ) : null}
      </div>
    );
  }

  function renderTurnActivityCards(turnIds: readonly string[] | undefined) {
    if (!turnIds || turnIds.length === 0) return null;
    const toolGroups: { groupKey: string; turnId: string; tools: ChatToolCallCardState[] }[] = [];
    const approvals: ChatApprovalCardState[] = [];
    for (const tid of turnIds) {
      const turnTools: ChatToolCallCardState[] = [];
      for (const tc of toolCallsByTurnId.get(tid) ?? []) {
        if (!renderedToolCardKeys.has(tc.key)) {
          renderedToolCardKeys.add(tc.key);
          turnTools.push(tc);
        }
      }
      if (turnTools.length > 0) {
        toolGroups.push({ groupKey: tid, turnId: tid, tools: turnTools });
      }
      for (const ap of approvalsByTurnId.get(tid) ?? []) {
        if (!renderedApprovalCardKeys.has(ap.key)) {
          renderedApprovalCardKeys.add(ap.key);
          approvals.push(ap);
        }
      }
    }
    if (toolGroups.length === 0 && approvals.length === 0) return null;
    return (
      <>
        {toolGroups.map((group) =>
          renderToolWorkGroup(group.groupKey, group.tools, group.turnId),
        )}
        {approvals.map((approvalCard) => (
          <InlineApprovalCard
            key={approvalCard.key}
            card={approvalCard}
            resolving={
              approvalCard.decisionCardId !== undefined &&
              resolvingCardIds.has(approvalCard.decisionCardId)
            }
            error={
              approvalCard.decisionCardId
                ? approvalErrors[approvalCard.decisionCardId]
                : undefined
            }
            onApprove={(cardId) => void handleResolveApproval(cardId, true)}
            onReject={(cardId, note) =>
              void handleResolveApproval(cardId, false, note)
            }
            sessionId={activeSession?.id}
            onDismissError={dismissApprovalError}
          />
        ))}
      </>
    );
  }

  function renderTerminalBubble(item: TerminalBubble) {
    renderedTerminalTurnIds.add(item.turnId);
    const isInterrupted = item.status === "interrupted";
    const statusLabel = formatTurnStatusLabel(item.status);
    return (
      <article
        key={`reconciled-${item.turnId}`}
        aria-label={`${activeSession?.agent_name ?? "Agent"} message`}
        className={`agent-chat-bubble is-agent${
          item.status === "failed"
            ? " is-error"
            : item.status === "completed"
              ? ""
              : ` is-${item.status}`
        }`}
      >
        <div className="agent-chat-bubble-head">
          <strong>{activeSession?.agent_name}</strong>
          {item.status !== "completed" ? (
            <>
              <span className={turnStatusPillClass(item.status)}>
                {statusLabel}
              </span>
              <CopyErrorButton
                details={{
                  title: `Turn ${statusLabel}`,
                  message: item.error,
                  failedTools: failedToolDetails(
                    toolCallsByTurnId.get(item.turnId),
                  ),
                  agentName: activeSession?.agent_name,
                  sessionId: activeSession?.id,
                  turnId: item.turnId,
                  timestamp: item.endedAt,
                }}
              />
            </>
          ) : null}
          {item.endedAt ? (
            <span className="agent-chat-bubble-time">
              {formatRelativeTime(item.endedAt)}
            </span>
          ) : null}
        </div>
        {item.text ? (
          <div className="agent-chat-bubble-body">
            <SafeMarkdown content={item.text} />
          </div>
        ) : null}
        {item.error && !isInterrupted ? (
          <div className="form-error" role="alert">
            {item.error}
          </div>
        ) : item.error || !item.text ? (
          <p className="chat-turn-ended-note">
            {item.error ??
              (isInterrupted
                ? "The turn was interrupted before a reply was written."
                : "The turn ended without a reply.")}
          </p>
        ) : null}
      </article>
    );
  }

  /** Tool work, approvals and the outcome of turns that have no saved agent message. */
  function renderUnansweredTurns(turnIds: readonly string[] | undefined) {
    return (
      <>
        {renderTurnActivityCards(turnIds)}
        {turnIds?.map((turnId) => {
          const item = terminalBubblesByTurnId.get(turnId);
          return item ? renderTerminalBubble(item) : null;
        })}
      </>
    );
  }

  const panelCanAttachWorktree = Boolean(
    scopeKind && scopeKind !== "workspace" && productId,
  );
  // Keep turnByOwnerMsgId referenced for future extension / lint hygiene.
  void turnByOwnerMsgId;

  const panelBody = (
    <div className="agent-chat-shell">
      {!hideSessionRail ? (
        <header className="agent-chat-head">
          <div className="agent-chat-head-copy">
            <div className="agent-chat-head-eyebrow-row">
              <span className="dash-eyebrow">Interactive Agent Chat</span>
              {scopeKind ? (
                <span className="pill">
                  {formatScopeLabel(scopeKind, productName, productId)}
                </span>
              ) : null}
              {isScopeArchived ? (
                <span className="pill pill-stopped">Archived Product</span>
              ) : null}
            </div>
            <h2 id={headingId} className="agent-chat-title">
              {resolvedHeading}
            </h2>
            <p className="agent-chat-sub">{resolvedSubheading}</p>
          </div>
          {onClose ? (
            <button
              type="button"
              className="btn btn-sm btn-ghost"
              onClick={onClose}
            >
              Close
            </button>
          ) : null}
        </header>
      ) : null}

      {isScopeArchived ? (
        <div className="offline-banner agent-chat-banner" role="status">
          <span>
            This product is archived. Existing chat transcripts remain readable
            and active sessions can still be archived, but starting new chats or
            posting new messages is disabled.
          </span>
        </div>
      ) : null}

      <div
        className={`agent-chat-workspace${hideSessionRail ? " is-single-pane" : ""}`}
      >
        {/* Built-in session list rail (hidden when ChatHubView supplies the hub sidebar) */}
        {!hideSessionRail ? (
          <aside
            className="agent-chat-rail"
            aria-label="Agent chat sessions list"
          >
            <div className="agent-chat-rail-head">
              <button
                type="button"
                className="header-action is-primary"
                disabled={isScopeArchived || selectableAgents.length === 0}
                onClick={openNewChatForm}
              >
                + New Chat
              </button>
              <label className="agent-chat-archived-toggle">
                <input
                  type="checkbox"
                  checked={includeArchived}
                  onChange={(e) => setIncludeArchived(e.target.checked)}
                />
                <span>Archived</span>
              </label>
            </div>

            <div className="agent-chat-session-list">
              <StaleDataBanner
                query={sessionsQuery}
                message="Unable to refresh chats"
              />
              {sessionsQuery.isLoading ? (
                <div className="agent-chat-rail-empty">Loading chats...</div>
              ) : sessionsQuery.isError && !sessionsQuery.data ? (
                <div className="agent-chat-rail-empty" role="alert">
                  {sessionsQuery.error instanceof ApiError
                    ? sessionsQuery.error.message
                    : "Unable to load chat sessions."}
                </div>
              ) : sessions.length === 0 ? (
                <div className="agent-chat-rail-empty">
                  No {includeArchived ? "" : "active "}chats yet.
                  {!isScopeArchived && selectableAgents.length > 0
                    ? " Start a new chat with an agent."
                    : ""}
                </div>
              ) : (
                sessions.map((session) => {
                  const isSelected =
                    !creatingNew && activeSessionId === session.id;
                  const unreadCount = getSessionUnreadCount(session);
                  return (
                    <button
                      key={session.id}
                      type="button"
                      className={`agent-chat-session-item${isSelected ? " is-active" : ""}${session.status === "archived" ? " is-archived" : ""}`}
                      aria-current={isSelected ? "true" : undefined}
                      onClick={() => selectSession(session.id)}
                    >
                      <div className="agent-chat-session-top">
                        <span className="agent-chat-session-title">
                          {session.title}
                        </span>
                        <span className="agent-chat-session-badges">
                          {unreadCount > 0 ? (
                            <span className="nav-badge">{unreadCount}</span>
                          ) : null}
                          {session.pinned ? (
                            <span className="agent-chat-pin-badge">Pinned</span>
                          ) : null}
                          {session.status === "archived" ? (
                            <span className="pill">Archived</span>
                          ) : null}
                        </span>
                      </div>
                      <div className="agent-chat-session-meta">
                        <span>{session.agent_name}</span>
                        <span>·</span>
                        <span>
                          {formatRuntimeLabel(session.agent_runtime_kind)}
                        </span>
                        <span>·</span>
                        <span>
                          {session.message_count}{" "}
                          {session.message_count === 1 ? "msg" : "msgs"}
                        </span>
                      </div>
                      {session.last_message_preview ? (
                        <p className="agent-chat-session-preview">
                          {session.last_message_preview}
                        </p>
                      ) : null}
                      <span className="agent-chat-session-time">
                        {formatRelativeTime(session.last_message_at)}
                      </span>
                    </button>
                  );
                })
              )}
            </div>
          </aside>
        ) : null}

        {/* Main transcript / new-chat column */}
        <div className="agent-chat-main">
          {creatingNew ? (
            <form
              className="agent-chat-new-form"
              onSubmit={handleCreateSubmit}
              aria-label="New agent chat session"
            >
              <div className="agent-chat-new-head">
                <h3 className="agent-chat-new-title">Start a New Agent Chat</h3>
                <button
                  type="button"
                  className="btn btn-sm btn-ghost"
                  onClick={() => {
                    setCreatingNew(false);
                    setCreateError(null);
                  }}
                >
                  Cancel
                </button>
              </div>

              <div className="form-field">
                <label htmlFor={`${headingId}-agent-select`}>Agent</label>
                <select
                  id={`${headingId}-agent-select`}
                  className="field-select inbox-field-control"
                  value={newAgentId}
                  disabled={
                    Boolean(listFilterAgentId) ||
                    isScopeArchived ||
                    selectableAgents.length === 0
                  }
                  onChange={(e) => {
                    setNewAgentId(e.target.value);
                    setNewAutonomyOverride("");
                  }}
                >
                  {scopedAgents.length === 0 ? (
                    <option value="">No agents available</option>
                  ) : (
                    scopedAgents.map((agent) => (
                      <option
                        key={agent.id}
                        value={agent.id}
                        disabled={agent.status === "disabled"}
                      >
                        {formatAgentOptionLabel(agent)}
                      </option>
                    ))
                  )}
                </select>
              </div>

              {selectedNewAgent ? (
                (() => {
                  const hostOffline =
                    selectedNewAgent.harness_auth_status === "host_offline" ||
                    selectedNewAgent.host_status === "offline";
                  if (hostOffline) {
                    return (
                      <div className="provider-readiness-callout" role="status">
                        <span>
                          Host{" "}
                          <strong>
                            {selectedNewAgent.host_name ??
                              selectedNewAgent.host_id ??
                              "Assigned host"}
                          </strong>{" "}
                          is offline.
                        </span>
                        {onNavigateHosts ? (
                          <button
                            type="button"
                            className="roster-inline-link"
                            onClick={onNavigateHosts}
                          >
                            Settings → Hosts
                          </button>
                        ) : (
                          <a
                            href="/settings?tab=hosts"
                            className="roster-inline-link"
                          >
                            Settings → Hosts
                          </a>
                        )}
                      </div>
                    );
                  }
                  const agentAuth = selectedNewAgent.harness_auth_status;
                  if (agentAuth && agentAuth !== "connected") {
                    return (
                      <div className="provider-readiness-callout" role="status">
                        <span>
                          <strong>{selectedNewAgent.name}</strong> (
                          {formatRuntimeLabel(selectedNewAgent.runtime)} on{" "}
                          {selectedNewAgent.host_name ?? selectedNewAgent.host_id ?? "Local Host"}) ·{" "}
                          {formatAgentAuthStatusLabel(agentAuth)}
                        </span>
                        {onNavigateAgentSettings ? (
                          <button
                            type="button"
                            className="roster-inline-link"
                            onClick={() =>
                              onNavigateAgentSettings(selectedNewAgent.id)
                            }
                          >
                            Open Agent Settings
                          </button>
                        ) : (
                          <a
                            href={`/agents?configure=${encodeURIComponent(selectedNewAgent.id)}`}
                            className="roster-inline-link"
                          >
                            Open Agent Settings
                          </a>
                        )}
                      </div>
                    );
                  }
                  const prov =
                    agentAuth === undefined
                      ? providersByRuntime.get(selectedNewAgent.runtime)
                      : undefined;
                  if (!prov || prov.status === "connected") return null;
                  return (
                    <div className="provider-readiness-callout" role="status">
                      <span>
                        <strong>{prov.display_name}</strong> is{" "}
                        {formatProviderStatusLabel(prov.status).toLowerCase()}.
                      </span>
                      {onNavigateAgentSettings ? (
                        <button
                          type="button"
                          className="roster-inline-link"
                          onClick={() =>
                            onNavigateAgentSettings(selectedNewAgent.id)
                          }
                        >
                          Open Agent Settings
                        </button>
                      ) : onNavigateProviders ? (
                        <button
                          type="button"
                          className="roster-inline-link"
                          onClick={onNavigateProviders}
                        >
                          Agent Settings
                        </button>
                      ) : (
                        <a
                          href={`/agents?configure=${encodeURIComponent(selectedNewAgent.id)}`}
                          className="roster-inline-link"
                        >
                          Open Agent Settings
                        </a>
                      )}
                    </div>
                  );
                })()
              ) : null}

              <div className="form-field">
                <label htmlFor={`${headingId}-chat-title`}>
                  Title (optional)
                </label>
                <input
                  id={`${headingId}-chat-title`}
                  className="field-input inbox-field-control"
                  value={newTitle}
                  maxLength={160}
                  disabled={isScopeArchived}
                  onChange={(e) => setNewTitle(e.target.value)}
                  placeholder="Auto-generated from agent and scope if omitted"
                />
              </div>

              {panelCanAttachWorktree ? (
                <div className="form-row-2">
                  <div className="form-field">
                    <label htmlFor={`${headingId}-chat-repo`}>
                      Repository worktree (optional)
                    </label>
                    <input
                      id={`${headingId}-chat-repo`}
                      className="field-input inbox-field-control mono-ref"
                      value={newRepo}
                      disabled={isScopeArchived}
                      onChange={(e) => setNewRepo(e.target.value)}
                      placeholder="owner/repository"
                    />
                  </div>
                  <div className="form-field">
                    <label htmlFor={`${headingId}-chat-base-ref`}>
                      Base branch (optional)
                    </label>
                    <input
                      id={`${headingId}-chat-base-ref`}
                      className="field-input inbox-field-control mono-ref"
                      value={newBaseRef}
                      disabled={isScopeArchived || newRepo.trim().length === 0}
                      onChange={(e) => setNewBaseRef(e.target.value)}
                      placeholder="main"
                    />
                  </div>
                </div>
              ) : (
                <p className="chat-hub-field-hint">
                  Isolated Git worktrees require a Product, Project, or Ticket
                  scope.
                </p>
              )}

              {selectedNewAgent ? (
                <div className="form-field">
                  <label htmlFor={`${headingId}-chat-autonomy`}>
                    Session Autonomy Override (step-down only)
                  </label>
                  <select
                    id={`${headingId}-chat-autonomy`}
                    className="field-select inbox-field-control"
                    value={newAutonomyOverride}
                    disabled={isScopeArchived}
                    onChange={(e) =>
                      setNewAutonomyOverride(
                        e.target.value as ChatAutonomyMode | "",
                      )
                    }
                  >
                    <option value="">
                      Inherit agent default (
                      {formatAutonomyModeLabel(
                        selectedNewAgent.chat_autonomy_mode,
                      )}
                      )
                    </option>
                    {allowedStepDownOptions.map((opt) => (
                      <option key={opt.value} value={opt.value}>
                        {opt.label}
                      </option>
                    ))}
                  </select>
                </div>
              ) : null}

              <label className="agent-chat-pin-check">
                <input
                  type="checkbox"
                  checked={newPinned}
                  disabled={isScopeArchived}
                  onChange={(e) => setNewPinned(e.target.checked)}
                />
                <span>Pin this chat to the top of the list</span>
              </label>

              {createError ? (
                <div className="form-error" role="alert">
                  {createError}
                </div>
              ) : null}

              <div className="agent-chat-new-actions">
                <button
                  type="submit"
                  className="inbox-btn inbox-btn-primary roster-btn-sm"
                  disabled={
                    isScopeArchived ||
                    !selectedAgentIsEligible ||
                    createSessionMutation.isPending
                  }
                >
                  {createSessionMutation.isPending
                    ? "Starting..."
                    : "Start Chat"}
                </button>
              </div>
            </form>
          ) : activeSession ? (
            <>
              {/* Active session toolbar */}
              <div className="agent-chat-session-bar">
                <span className="agent-chat-avatar" aria-hidden="true">
                  {formatAgentInitials(activeSession.agent_name)}
                </span>
                {renaming ? (
                  <form
                    className="agent-chat-rename-form"
                    onSubmit={handleRenameSubmit}
                  >
                    <input
                      ref={renameInputRef}
                      aria-label="Rename chat session"
                      className="field-input inbox-field-control agent-chat-rename-input"
                      value={renameDraft}
                      maxLength={160}
                      disabled={isScopeArchived || isUpdatePendingForActive}
                      autoFocus
                      onChange={(e) => setRenameDraft(e.target.value)}
                    />
                    <button
                      type="submit"
                      className="header-action is-primary"
                      disabled={isScopeArchived || isUpdatePendingForActive}
                    >
                      Save
                    </button>
                    <button
                      type="button"
                      className="header-action"
                      onClick={() => {
                        setRenaming(false);
                        setRenameDraft("");
                        clearActionError("rename");
                      }}
                    >
                      Cancel
                    </button>
                  </form>
                ) : (
                  <h3
                    className="agent-chat-session-bar-title"
                    title={activeSession.title}
                  >
                    {activeSession.title}
                  </h3>
                )}
                <p
                  className="agent-chat-session-bar-meta"
                  title={sessionMeta}
                >
                  {sessionMeta}
                </p>
                <div className="agent-chat-session-bar-status">
                  {activeSession.pinned ? (
                    <span className="agent-chat-pin-badge">Pinned</span>
                  ) : null}
                  {isSnoozed ? (
                    <span className="pill pill-blocked">Snoozed</span>
                  ) : null}
                  {activeSession.status === "archived" ? (
                    <span className="pill">Archived</span>
                  ) : null}
                  {streamState === "open" ? (
                    <span
                      className="chat-stream-pill is-live"
                      title="Live SSE stream connected"
                    >
                      Live
                    </span>
                  ) : streamState === "reconnecting" ? (
                    <span className="chat-stream-pill is-reconnecting">
                      Reconnecting
                    </span>
                  ) : streamState === "error" ? (
                    <span className="chat-stream-error-group">
                      <span
                        className="pill pill-stopped"
                        role="status"
                        title="Live SSE stream disconnected"
                      >
                        Disconnected
                      </span>
                      {streamErrorAt ? null : (
                        <button
                          type="button"
                          className="roster-inline-link"
                          onClick={handleManualReconnect}
                        >
                          Reconnect
                        </button>
                      )}
                    </span>
                  ) : null}
                </div>
              </div>

              {isActiveHostOffline ? (
                <div
                  className="provider-readiness-callout agent-chat-provider-callout"
                  role="status"
                >
                  <span>
                    Host{" "}
                    <strong>
                      {activeSessionAgent?.host_name ??
                        activeSessionAgent?.host_id ??
                        "Assigned host"}
                    </strong>{" "}
                    is currently offline. Reconnect <code>dispatch-host</code>{" "}
                    to run live chat turns with{" "}
                    <strong>{activeSession.agent_name}</strong>.
                  </span>
                  {onNavigateHosts ? (
                    <button
                      type="button"
                      className="roster-inline-link"
                      onClick={onNavigateHosts}
                    >
                      Open Settings → Hosts
                    </button>
                  ) : (
                    <a
                      href="/settings?tab=hosts"
                      className="roster-inline-link"
                    >
                      Open Settings → Hosts
                    </a>
                  )}
                </div>
              ) : isProviderDisconnected ? (
                <div
                  className="provider-readiness-callout agent-chat-provider-callout"
                  role="status"
                >
                  <span>
                    <strong>{activeSession.agent_name}</strong> ·{" "}
                    {formatRuntimeLabel(activeSession.agent_runtime_kind)} on{" "}
                    {activeSessionAgent?.host_name ?? activeSessionAgent?.host_id ?? "Local Host"}.{" "}
                    {activeAgentAuthStatus === "binary_missing"
                      ? "Harness CLI not found. Install it on this host or change the assigned host."
                      : activeAgentAuthStatus === "auth_required"
                        ? "Sign in to this harness to run live chat turns."
                        : `Harness status: ${disconnectedProviderStatusText}. Check Agent Settings to run live chat turns.`}
                  </span>
                  {onNavigateAgentSettings ? (
                    <button
                      type="button"
                      className="roster-inline-link"
                      onClick={() =>
                        onNavigateAgentSettings(activeSession.agent_id)
                      }
                    >
                      Open Agent Settings
                    </button>
                  ) : onNavigateProviders ? (
                    <button
                      type="button"
                      className="roster-inline-link"
                      onClick={onNavigateProviders}
                    >
                      Open Agent Settings
                    </button>
                  ) : (
                    <a
                      href={`/agents?configure=${encodeURIComponent(activeSession.agent_id)}`}
                      className="roster-inline-link"
                    >
                      Open Agent Settings
                    </a>
                  )}
                </div>
              ) : null}

              {rollbackNotice ? (
                <div
                  className="success-banner agent-chat-inline-alert"
                  role="status"
                >
                  <span>{rollbackNotice}</span>
                  <button
                    type="button"
                    className="btn btn-sm btn-ghost"
                    onClick={() => setRollbackNotice(null)}
                  >
                    Dismiss
                  </button>
                </div>
              ) : null}

              {compactNotice ? (
                <div
                  className="success-banner agent-chat-inline-alert"
                  role="status"
                >
                  <span>{compactNotice}</span>
                  <button
                    type="button"
                    className="btn btn-sm btn-ghost"
                    onClick={() => setCompactNotice(null)}
                  >
                    Dismiss
                  </button>
                </div>
              ) : null}

              {/* A failed send already says what is wrong, and its Retry refreshes the chat too. */}
              {failedSend ? null : (
                <StaleDataBanner
                  query={detailQuery.isError ? detailQuery : turnsQuery}
                  // The transcript shows without its turns, but not the other way round: a chat
                  // that never loaded has its error in the transcript's place.
                  hasData={
                    detailQuery.data !== undefined ||
                    (!detailQuery.isError && turnsQuery.data !== undefined)
                  }
                  message={
                    !detailQuery.isError && turnsQuery.data === undefined
                      ? "Unable to load chat turns"
                      : "Unable to refresh this chat"
                  }
                  className="agent-chat-inline-alert"
                  sessionId={activeSession.id}
                  onRetry={() => {
                    void detailQuery.refetch();
                    void turnsQuery.refetch();
                  }}
                />
              )}

              {streamState === "error" && streamErrorAt ? (
                <ErrorBanner
                  className="agent-chat-inline-alert"
                  details={{
                    title: "Live stream failed",
                    message: STREAM_ERROR_MESSAGE,
                    sessionId: activeSession.id,
                    timestamp: streamErrorAt,
                  }}
                  retryLabel="Reconnect"
                  onRetry={handleManualReconnect}
                  onDismiss={() => setStreamErrorAt(null)}
                />
              ) : null}

              {actionError ? (
                <ErrorBanner
                  className="agent-chat-inline-alert"
                  details={{
                    title: ACTION_ERROR_TITLES[actionError.kind],
                    message: actionError.message,
                    sessionId: activeSession.id,
                    turnId: actionError.turnId,
                    timestamp: actionError.at,
                  }}
                  onRetry={actionError.retry}
                  onDismiss={() => setActionError(null)}
                />
              ) : null}

              {/* Transcript log */}
              <div className="agent-chat-transcript-wrap">
                <div
                  ref={transcriptRef}
                  className="agent-chat-transcript"
                  role="log"
                  aria-label={`Transcript for ${activeSession.title}`}
                  onScroll={handleTranscriptScroll}
                >
                  <div
                    ref={transcriptContentRef}
                    className="agent-chat-transcript-inner"
                  >
                {detailQuery.isLoading && !detailQuery.data ? (
                  <div className="agent-chat-empty-thread">
                    Loading transcript...
                  </div>
                ) : detailQuery.isError && !detailQuery.data ? (
                  <div className="form-error" role="alert">
                    {detailQuery.error instanceof ApiError
                      ? detailQuery.error.message
                      : "Unable to load chat transcript."}
                  </div>
                ) : transcript.length === 0 &&
                  reconciledTerminalBubbles.length === 0 &&
                  runtimeState.commsRoomsOpened.length === 0 &&
                  !runtimeState.toolCalls.some((c) =>
                    isTurnInVisibleWindow(c.turnId),
                  ) &&
                  !effectiveApprovals.some(
                    (c) =>
                      c.status === "pending" ||
                      isTurnInVisibleWindow(c.turnId),
                  ) &&
                  !activeStreamingText ? (
                  <div className="agent-chat-empty-thread">
                    <strong>Start talking with {activeSession.agent_name}</strong>
                    <span>
                      Ask about architecture, current work, blockers, or
                      planning decisions. Turns stream live and persist in this
                      thread.
                    </span>
                  </div>
                ) : (
                  <>
                    {hasMoreMessages ? (
                      <div
                        ref={topHistorySentinelRef}
                        className="chat-history-load-more"
                      >
                        <button
                          type="button"
                          className="btn btn-sm btn-ghost chat-history-load-btn"
                          disabled={loadingOlderMessages}
                          onClick={() => void loadEarlierMessages()}
                        >
                          {loadingOlderMessages
                            ? "Loading earlier messages..."
                            : "Load earlier messages"}
                        </button>
                        {olderLoadError ? (
                          <span className="form-error" role="alert">
                            {olderLoadError}
                          </span>
                        ) : null}
                      </div>
                    ) : null}
                    {transcript.map((entry) => {
                      if (entry.kind === "question") {
                        const { question } = entry;
                        return (
                          <InlineQuestionCard
                            key={`question-${question.id}`}
                            question={question}
                            highlighted={question.id === linkedQuestionId}
                            onAnswer={(item, body) => {
                              setHasInteractedWithSession(true);
                              return questionActions.answer(item, body);
                            }}
                            onDismiss={(item) => {
                              setHasInteractedWithSession(true);
                              return questionActions.dismiss(item);
                            }}
                          />
                        );
                      }
                      if (entry.kind === "room_closed") {
                        return (
                          <RoomOutcomeCard
                            key={`room-closed-${entry.room.roomId}`}
                            room={entry.room}
                            onOpenCommsRoom={onOpenCommsRoom}
                          />
                        );
                      }
                      const msg = entry.message;
                      if (isRoomBridgeMessage(msg)) {
                        return (
                          <div
                            key={msg.id}
                            className="agent-chat-turn-unit is-owner-turn"
                          >
                            <details className="chat-bridge-note">
                              <summary>
                                Room outcome sent to {activeSession.agent_name}
                              </summary>
                              <SafeMarkdown content={msg.content} />
                            </details>
                            {renderUnansweredTurns(
                              turnCardAnchorByMsgId.afterOwner.get(msg.id),
                            )}
                          </div>
                        );
                      }
                      const statusLabel = formatMessageStatusLabel(msg.status);
                      const isOwner = msg.role === "owner";
                      const speaker = isOwner
                        ? "You"
                        : msg.role === "system"
                          ? "System"
                          : activeSession.agent_name;
                      const isHonestDegraded =
                        msg.status === "unavailable" || msg.status === "error";
                      const linkedTurn =
                        msg.role === "agent"
                          ? turnByAgentMsgId.get(msg.id)
                          : undefined;
                      const linkedCheckpoint = linkedTurn
                        ? runtimeState.checkpointsByTurn.get(linkedTurn.id)
                        : undefined;
                      if (linkedCheckpoint) {
                        renderedCheckpointTurnIds.add(linkedCheckpoint.turnId);
                      }
                      const beforeAgentTurnIds =
                        msg.role === "agent"
                          ? turnCardAnchorByMsgId.beforeAgent.get(msg.id)
                          : undefined;
                      const afterOwnerTurnIds =
                        msg.role === "owner"
                          ? turnCardAnchorByMsgId.afterOwner.get(msg.id)
                          : undefined;
                      return (
                        <div
                          key={msg.id}
                          className={`agent-chat-turn-unit ${isOwner ? "is-owner-turn" : "is-agent-turn"}`}
                        >
                          {renderTurnActivityCards(beforeAgentTurnIds)}
                          <article
                            aria-label={`${speaker} message`}
                            className={`agent-chat-bubble ${
                              isOwner
                                ? "is-owner"
                                : msg.role === "system"
                                  ? "is-system"
                                  : "is-agent"
                            }${isHonestDegraded ? ` is-${msg.status}` : ""}`}
                          >
                            <div className="agent-chat-bubble-head">
                              <strong>{speaker}</strong>
                              {statusLabel ? (
                                <span
                                  className={`pill ${msg.status === "error" ? "pill-stopped" : "pill-blocked"}`}
                                >
                                  {statusLabel}
                                </span>
                              ) : linkedTurn?.status === "interrupted" ? (
                                <span
                                  className={turnStatusPillClass("interrupted")}
                                >
                                  {formatTurnStatusLabel("interrupted")}
                                </span>
                              ) : null}
                              {isHonestDegraded ||
                              (linkedTurn &&
                                linkedTurn.status !== "completed" &&
                                isTerminalTurnStatus(linkedTurn.status)) ? (
                                <CopyErrorButton
                                  details={{
                                    title: `Turn ${
                                      linkedTurn
                                        ? formatTurnStatusLabel(linkedTurn.status)
                                        : statusLabel
                                    }`,
                                    message:
                                      linkedTurn?.error_summary ??
                                      (isHonestDegraded
                                        ? msg.content
                                        : undefined),
                                    failedTools: failedToolDetails(
                                      linkedTurn &&
                                        toolCallsByTurnId.get(linkedTurn.id),
                                    ),
                                    agentName: activeSession.agent_name,
                                    sessionId: activeSession.id,
                                    turnId: linkedTurn?.id,
                                    timestamp: msg.created_at,
                                  }}
                                />
                              ) : null}
                              {msg.model ? (
                                <span className="ticket-id">
                                  {formatModelDisplayLabel(msg.model)}
                                </span>
                              ) : null}
                              <span className="agent-chat-bubble-time">
                                {formatRelativeTime(msg.created_at)}
                              </span>
                            </div>
                            <div className="agent-chat-bubble-body">
                              <SafeMarkdown content={msg.content} />
                            </div>
                          </article>
                          {renderUnansweredTurns(afterOwnerTurnIds)}

                          {linkedCheckpoint && linkedTurn ? (
                            <div
                              className="chat-checkpoint-bar"
                              aria-label={`Checkpoint for turn ${linkedTurn.turn_seq}`}
                            >
                              <div className="chat-checkpoint-meta">
                                <span className="pill pill-done">
                                  Checkpoint · Turn #{linkedTurn.turn_seq}
                                </span>
                                <code className="mono-ref">
                                  {linkedCheckpoint.checkpointRef}
                                </code>
                              </div>
                              <div className="chat-checkpoint-actions">
                                <button
                                  type="button"
                                  className="btn btn-sm btn-ghost"
                                  onClick={() =>
                                    setDiffTarget((curr) =>
                                      curr?.sessionId === activeSession.id &&
                                      curr.turnId === linkedTurn.id
                                        ? null
                                        : {
                                            sessionId: activeSession.id,
                                            turnId: linkedTurn.id,
                                          },
                                    )
                                  }
                                >
                                  {activeDiffTurnId === linkedTurn.id
                                    ? "Hide Diff"
                                    : "View Diff"}
                                </button>
                                <button
                                  type="button"
                                  className="btn btn-sm btn-ghost"
                                  disabled={
                                    isTurnBusy ||
                                    isScopeArchived ||
                                    isSessionArchived ||
                                    isRollbackPendingForActive
                                  }
                                  onClick={() =>
                                    setRollbackConfirmTarget({
                                      sessionId: activeSession.id,
                                      turnId: linkedTurn.id,
                                    })
                                  }
                                >
                                  Rollback
                                </button>
                              </div>
                            </div>
                          ) : null}
                        </div>
                      );
                    })}

                    {/* Unattached / in-flight tool-call groups strictly scoped to the visible turn window */}
                    {(() => {
                      const unattachedByTurn = new Map<
                        string,
                        ChatToolCallCardState[]
                      >();
                      const unattachedOrder: string[] = [];
                      for (const toolCard of runtimeState.toolCalls) {
                        if (
                          renderedToolCardKeys.has(toolCard.key) ||
                          !isTurnInVisibleWindow(toolCard.turnId) ||
                          isTurnAwaitingHistory(toolCard.turnId)
                        ) {
                          continue;
                        }
                        const tid = toolCard.turnId ?? "unattached";
                        if (!unattachedByTurn.has(tid)) {
                          unattachedOrder.push(tid);
                          unattachedByTurn.set(tid, []);
                        }
                        unattachedByTurn.get(tid)!.push(toolCard);
                      }
                      return unattachedOrder.map((tid) =>
                        renderToolWorkGroup(
                          `unattached:${tid}`,
                          unattachedByTurn.get(tid)!,
                          tid === "unattached" ? undefined : tid,
                        ),
                      );
                    })()}

                    {effectiveApprovals
                      .filter(
                        (approvalCard) =>
                          !renderedApprovalCardKeys.has(approvalCard.key) &&
                          (approvalCard.status === "pending" ||
                            isTurnInVisibleWindow(approvalCard.turnId)),
                      )
                      .map((approvalCard) => (
                        <InlineApprovalCard
                          key={approvalCard.key}
                          card={approvalCard}
                          resolving={
                            approvalCard.decisionCardId !== undefined &&
                            resolvingCardIds.has(approvalCard.decisionCardId)
                          }
                          error={
                            approvalCard.decisionCardId
                              ? approvalErrors[approvalCard.decisionCardId]
                              : undefined
                          }
                          onApprove={(cardId) =>
                            void handleResolveApproval(cardId, true)
                          }
                          onReject={(cardId, note) =>
                            void handleResolveApproval(cardId, false, note)
                          }
                          sessionId={activeSession?.id}
                          onDismissError={dismissApprovalError}
                        />
                      ))}

                    {/* Standalone checkpoints (strictly for turns in the visible window without a persisted agent reply) */}
                    {Array.from(runtimeState.checkpointsByTurn.values())
                      .filter(
                        (cp) =>
                          !renderedCheckpointTurnIds.has(cp.turnId) &&
                          isTurnInVisibleWindow(cp.turnId),
                      )
                      .map((cp) => {
                        const turnItem = turns.find((t) => t.id === cp.turnId);
                        const seqLabel = turnItem?.turn_seq ?? "?";
                        return (
                          <div
                            key={cp.turnId}
                            className="chat-checkpoint-bar"
                            aria-label={`Checkpoint for turn ${seqLabel}`}
                          >
                            <div className="chat-checkpoint-meta">
                              <span className="pill pill-done">
                                Checkpoint · Turn #{seqLabel}
                              </span>
                              <code className="mono-ref">
                                {cp.checkpointRef}
                              </code>
                            </div>
                            <div className="chat-checkpoint-actions">
                              <button
                                type="button"
                                className="btn btn-sm btn-ghost"
                                onClick={() =>
                                  setDiffTarget((curr) =>
                                    curr?.sessionId === activeSession.id &&
                                    curr.turnId === cp.turnId
                                      ? null
                                      : {
                                          sessionId: activeSession.id,
                                          turnId: cp.turnId,
                                        },
                                  )
                                }
                              >
                                {activeDiffTurnId === cp.turnId
                                  ? "Hide Diff"
                                  : "View Diff"}
                              </button>
                              <button
                                type="button"
                                className="btn btn-sm btn-ghost"
                                disabled={
                                  isTurnBusy ||
                                  isScopeArchived ||
                                  isSessionArchived ||
                                  isRollbackPendingForActive
                                }
                                onClick={() =>
                                  setRollbackConfirmTarget({
                                    sessionId: activeSession.id,
                                    turnId: cp.turnId,
                                  })
                                }
                              >
                                Rollback
                              </button>
                            </div>
                          </div>
                        );
                      })}

                    {/* Agent Comms room jump link chips (keeps multi-agent transcripts out of personal /chat) */}
                    {runtimeState.commsRoomsOpened.length > 0 ? (
                      <div
                        className="chat-comms-links"
                        aria-label="Opened Agent Comms rooms"
                      >
                        {runtimeState.commsRoomsOpened.map((room) => (
                          <a
                            key={room.roomId}
                            href={`/comms?room=${encodeURIComponent(room.roomId)}`}
                            className="chat-comms-room-chip"
                            onClick={(e) => {
                              if (onOpenCommsRoom) {
                                e.preventDefault();
                                onOpenCommsRoom(room.roomId);
                              }
                            }}
                          >
                            <span className="chat-comms-room-chip-label">
                              Opened Agent Comms room:{" "}
                              <strong>{room.title}</strong>
                            </span>
                            <span
                              className="chat-comms-room-chip-arrow"
                              aria-hidden="true"
                            >
                              →
                            </span>
                          </a>
                        ))}
                      </div>
                    ) : null}

                    {/* Terminal turns whose owner message is not in the thread */}
                    {reconciledTerminalBubbles
                      .filter((item) => !renderedTerminalTurnIds.has(item.turnId))
                      .map(renderTerminalBubble)}

                    {/* Live streaming assistant delta bubble */}
                    {activeTurn && activeStreamingText ? (
                      <article
                        className="agent-chat-bubble is-agent is-streaming"
                        aria-label={`${activeSession.agent_name} message`}
                        aria-live="polite"
                      >
                        <div className="agent-chat-bubble-head">
                          <strong>{activeSession.agent_name}</strong>
                          <span className={turnStatusPillClass(activeTurn.status)}>
                            {formatTurnStatusLabel(activeTurn.status)}
                          </span>
                        </div>
                        <div className="agent-chat-bubble-body">
                          <SafeMarkdown
                            content={activeStreamingText}
                            isStreaming
                          />
                        </div>
                      </article>
                    ) : null}
                  </>
                )}

                {isTurnBusy && !activeStreamingText ? (
                  <div className="ai-note" role="status">
                    <span>
                      {activeTurn?.status === "awaiting_approval"
                        ? `${activeSession.agent_name} is paused waiting for approval...`
                        : activeTurn?.status === "queued"
                          ? `Queued turn for ${activeSession.agent_name}...`
                          : `Waiting for ${activeSession.agent_name} to reply...`}
                    </span>
                  </div>
                ) : null}
                  </div>
                </div>

                {showJumpToBottom ? (
                  <button
                    type="button"
                    className="chat-jump-bottom-btn"
                    onClick={scrollTranscriptToBottom}
                  >
                    ↓ Jump to bottom
                  </button>
                ) : null}
              </div>

              {/* Rollback Confirmation Bar */}
              {activeRollbackConfirmTurnId ? (
                <div
                  className="chat-rollback-confirm"
                  role="alertdialog"
                  aria-label="Confirm checkpoint rollback"
                >
                  <div className="chat-rollback-copy">
                    <strong>Roll back session worktree to checkpoint?</strong>
                    <span>
                      This restores files in the session worktree to the
                      selected turn checkpoint. Subsequent edits in the worktree
                      will be reverted.
                    </span>
                  </div>
                  <div className="chat-rollback-actions">
                    <button
                      type="button"
                      className="btn btn-sm btn-ghost"
                      disabled={isRollbackPendingForActive}
                      onClick={() => setRollbackConfirmTarget(null)}
                    >
                      Cancel
                    </button>
                    <button
                      type="button"
                      className="inbox-btn inbox-btn-warning roster-btn-sm"
                      disabled={isRollbackPendingForActive}
                      onClick={() => {
                        setHasInteractedWithSession(true);
                        rollbackMutation.mutate({
                          requestOrgId: orgId ?? null,
                          sessionId: activeSession.id,
                          turnId: activeRollbackConfirmTurnId,
                        });
                      }}
                    >
                      {isRollbackPendingForActive
                        ? "Rolling back..."
                        : "Confirm Rollback"}
                    </button>
                  </div>
                </div>
              ) : null}

              {/* Checkpoint Diff Drawer Panel */}
              {activeDiffTurnId ? (
                <section
                  className="chat-diff-panel"
                  aria-label="Checkpoint diff viewer"
                >
                  <div className="chat-diff-head">
                    <div className="chat-diff-title-group">
                      <strong>Checkpoint Diff</strong>
                      {diffQuery.data ? (
                        <>
                          <code className="mono-ref">
                            {diffQuery.data.checkpoint_ref}
                          </code>
                          {diffQuery.data.stat ? (
                            <span className="chat-diff-stat">
                              {diffQuery.data.stat}
                            </span>
                          ) : null}
                          {diffQuery.data.redaction_applied ? (
                            <span className="pill">Redacted</span>
                          ) : null}
                          {diffQuery.data.truncated ? (
                            <span className="pill pill-blocked">Truncated</span>
                          ) : null}
                        </>
                      ) : null}
                    </div>
                    <button
                      type="button"
                      className="btn btn-sm btn-ghost"
                      onClick={() => setDiffTarget(null)}
                    >
                      Close Diff
                    </button>
                  </div>
                  <div className="chat-diff-body">
                    {diffQuery.isLoading ? (
                      <div className="chat-diff-empty">Loading diff...</div>
                    ) : diffQuery.isError ? (
                      <div className="form-error" role="alert">
                        {diffQuery.error instanceof ApiError
                          ? diffQuery.error.message
                          : "Failed to load checkpoint diff."}
                      </div>
                    ) : diffQuery.data ? (
                      <UnifiedDiffViewer diff={diffQuery.data.unified_diff} />
                    ) : null}
                  </div>
                </section>
              ) : null}

              {/* Sub-agents visibility strip (shown only when sub-agents are active or recorded) */}
              {runtimeState.subAgents.length > 0 ? (() => {
                const runningSubAgentsCount = runtimeState.subAgents.filter(
                  (sa) => sa.status === "running",
                ).length;
                return (
                  <div
                    className="chat-subagents-strip"
                    aria-label="Session sub-agents"
                  >
                    <button
                      type="button"
                      className="chat-subagents-toggle"
                      aria-expanded={subAgentsExpanded}
                      onClick={() => setSubAgentsExpanded((open) => !open)}
                    >
                      <span className="chat-subagents-toggle-left">
                        <svg
                          className={`chat-hub-snoozed-chevron${subAgentsExpanded ? " is-open" : ""}`}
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
                        <span>
                          Sub-agents ({runtimeState.subAgents.length})
                        </span>
                        {runningSubAgentsCount > 0 ? (
                          <span className="chat-subagents-running-pill">
                            <span
                              className="chat-subagent-spinner"
                              aria-hidden="true"
                            />
                            {runningSubAgentsCount} running
                          </span>
                        ) : null}
                      </span>
                      <span className="chat-subagents-hint">
                        {subAgentsExpanded ? "Hide" : "Inspect"}
                      </span>
                    </button>
                    {subAgentsExpanded ? (
                      <ul className="chat-subagents-list">
                        {runtimeState.subAgents.map((sa) => {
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
                                onClick={() => setInspectedId(sa.id)}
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
                );
              })() : null}

              {inspectedAgent && (
                <SubAgentInspector
                  agent={inspectedAgent}
                  session={activeSession}
                  events={mergedEvents}
                  onClose={() => setInspectedId(null)}
                />
              )}

              <div className="agent-chat-dock">
                <ChatComposer
                  wrapRef={composerWrapRef}
                  textareaRef={composerTextareaRef}
                  textareaLabel={`Message ${activeSession.agent_name}`}
                  placeholder={
                    isScopeArchived
                      ? "Product is archived — messaging disabled"
                      : isSessionArchived
                        ? "Session is archived — restore to reply"
                        : isAgentDisabled
                          ? "Agent is disabled — messaging disabled"
                          : hasActiveTurn
                            ? canSteerNow
                              ? `Queue a follow-up or Steer ${activeSession.agent_name} mid-turn...`
                              : `Queue a follow-up for ${activeSession.agent_name}...`
                            : `Message ${activeSession.agent_name}... (Type / for commands & skills, Shift+Enter for newline)`
                  }
                  value={messageDraft}
                  valueBytes={draftBytes}
                  disabled={composerDisabled}
                  onValueChange={(nextVal) => {
                    setMessageDraft(nextVal);
                    if (slashDismissedDraft !== null) {
                      setSlashDismissedDraft(null);
                    }
                    if (
                      slashPaletteManualOpen &&
                      !/(?:^|\s)\/[a-zA-Z0-9_.:-]*$/.test(nextVal)
                    ) {
                      setSlashPaletteManualOpen(false);
                    }
                  }}
                  onKeyDown={handleComposerKeyDown}
                  onSubmit={handleSendSubmit}
                  slash={{
                    open: slashPaletteOpen,
                    query: slashQuery,
                    entries: filteredSlashEntries,
                    activeIndex: slashActiveIndex,
                    onActiveIndexChange: setSlashActiveIndex,
                    onSelect: applySlashEntry,
                    onToggle: () => {
                      if (slashPaletteOpen) {
                        setSlashPaletteManualOpen(false);
                        setSlashDismissedDraft(messageDraft);
                      } else {
                        setSlashDismissedDraft(null);
                        setSlashPaletteManualOpen(true);
                      }
                      composerTextareaRef.current?.focus();
                    },
                  }}
                  sendLabel={
                    isClientSendPending
                      ? "Sending..."
                      : hasActiveTurn
                        ? "Queue"
                        : "Send"
                  }
                  sendDisabled={composerDisabled || !hasDraft || isDraftTooLong}
                  notices={
                    <>
                      {isSessionArchived && !isScopeArchived ? (
                        <div className="agent-chat-notice" role="status">
                          This chat session is archived. Restore it to send new
                          messages.
                        </div>
                      ) : null}
                      {isAgentDisabled ? (
                        <div className="agent-chat-notice" role="status">
                          {activeSession.agent_name} is disabled. Existing transcripts
                          remain readable, but new messages are disabled.
                        </div>
                      ) : null}
                      {failedSend ? (
                        <ErrorBanner
                          details={{
                            title: "Send message failed",
                            message:
                              failedSend.error instanceof ApiError
                                ? failedSend.error.message
                                : "Failed to send message to agent.",
                            sessionId: activeSession.id,
                            timestamp: new Date(
                              failedSend.submittedAt,
                            ).toISOString(),
                          }}
                          retryDisabled={
                            !isTranscriptReady ||
                            isDraftTooLong ||
                            isSteerPendingForActive ||
                            isScopeArchived ||
                            isSessionArchived ||
                            isAgentDisabled
                          }
                          onRetry={() =>
                            // The draft may be an edit of the failed message.
                            hasDraft
                              ? handleSendSubmit()
                              : sendMessage(failedSend.content)
                          }
                          onDismiss={() =>
                            setDismissedSendErrorIds((prev) =>
                              new Set(prev).add(failedSend.id),
                            )
                          }
                        />
                      ) : null}
                    </>
                  }
                  tools={
                    <>
                      {(() => {
                        const usage = runtimeState.contextUsage;
                        const pct =
                          usage?.percent_used !== undefined &&
                          usage?.percent_used !== null
                            ? Math.max(0, Math.min(100, usage.percent_used))
                            : null;
                        const tone =
                          pct === null
                            ? "is-unknown"
                            : pct >= 90
                              ? "is-danger"
                              : pct >= 70
                                ? "is-warn"
                                : "is-ok";
                        const radius = 6.5;
                        const circumference = 2 * Math.PI * radius;
                        const dashOffset =
                          pct === null
                            ? circumference
                            : circumference * (1 - pct / 100);
                        const tokenText =
                          usage?.used_tokens !== undefined &&
                          usage?.max_tokens !== undefined
                            ? `${formatCompactTokens(usage.used_tokens)} / ${formatCompactTokens(usage.max_tokens)}`
                            : usage?.used_tokens !== undefined
                              ? `${formatCompactTokens(usage.used_tokens)} tokens`
                              : null;
                        const meterLabel =
                          pct !== null
                            ? tokenText
                              ? `${Math.round(pct)}% · ${tokenText}`
                              : `${Math.round(pct)}%`
                            : usage?.compacted_at
                              ? "Context · Compacted"
                              : "Context · Ready";
                        const meterTitle =
                          pct !== null
                            ? `Context window: ${Math.round(pct)}% used${tokenText ? ` (${tokenText})` : ""}${usage?.compacted_at ? ` · Last compacted ${formatRelativeTime(usage.compacted_at)}` : ""}`
                            : "Context window telemetry updates as provider token usage is reported.";
                        return (
                          <div
                            className={`chat-context-meter ${tone}`}
                            title={meterTitle}
                            aria-label={`Context window ${meterLabel}`}
                          >
                            <svg
                              className="chat-context-ring"
                              width="16"
                              height="16"
                              viewBox="0 0 16 16"
                              aria-hidden="true"
                            >
                              <circle
                                className="chat-context-ring-track"
                                cx="8"
                                cy="8"
                                r={radius}
                                fill="none"
                                strokeWidth="2"
                              />
                              <circle
                                className="chat-context-ring-fill"
                                cx="8"
                                cy="8"
                                r={radius}
                                fill="none"
                                strokeWidth="2"
                                strokeDasharray={circumference}
                                strokeDashoffset={dashOffset}
                                strokeLinecap="round"
                                transform="rotate(-90 8 8)"
                              />
                            </svg>
                            <span
                              className={`chat-context-label${pct === null ? " is-optional" : ""}`}
                            >
                              {pct !== null && tokenText ? (
                                <>
                                  {Math.round(pct)}%
                                  <span className="is-optional">
                                    {" "}
                                    · {tokenText}
                                  </span>
                                </>
                              ) : (
                                meterLabel
                              )}
                            </span>
                          </div>
                        );
                      })()}

                      <button
                        type="button"
                        className="chat-composer-tool-btn"
                        disabled={!canCompactNow}
                        title="Compact conversation context (/compact)"
                        onClick={triggerCompactSession}
                      >
                        {isCompactPendingForActive
                          ? "Compacting..."
                          : "Compact"}
                      </button>

                      {activeTurn ? (
                        <span
                          className={turnStatusPillClass(activeTurn.status)}
                          role="status"
                        >
                          {formatTurnStatusLabel(activeTurn.status)}
                        </span>
                      ) : null}
                      {runtimeState.queuedTurns.length > 0 ? (
                        <span className="chat-queued-count">
                          {runtimeState.queuedTurns.length} queued
                        </span>
                      ) : null}
                    </>
                  }
                  // While a turn runs, Stop stands alone until there is something to send.
                  showSend={!hasActiveTurn || hasDraft}
                  secondaryActions={
                    canSteerNow && hasDraft ? (
                      <button
                        type="button"
                        className="inbox-btn agent-chat-send-btn"
                        disabled={
                          composerDisabled ||
                          !hasDraft ||
                          isDraftTooLong ||
                          isSteerPendingForActive
                        }
                        onClick={handleSteerClick}
                      >
                        {isSteerPendingForActive ? "Steering..." : "Steer"}
                      </button>
                    ) : null
                  }
                  trailingActions={
                    activeTurn ? (
                      <button
                        type="button"
                        className="inbox-btn inbox-btn-warning agent-chat-send-btn"
                        disabled={isInterruptPendingForActive}
                        onClick={() => {
                          setHasInteractedWithSession(true);
                          interruptTurnMutation.mutate({
                            requestOrgId: orgId ?? null,
                            sessionId: activeSession.id,
                            turnId: activeTurn.id,
                          });
                        }}
                      >
                        {isInterruptPendingForActive ? "Stopping..." : "Stop"}
                      </button>
                    ) : null
                  }
                />

                <div
                  className="agent-chat-dock-actions"
                  role="group"
                  aria-label="Chat actions"
                >
                  <DockAction
                    icon="rename"
                    label="Rename"
                    disabled={isScopeArchived || isUpdatePendingForActive}
                    onClick={() => {
                      if (renaming) {
                        // Keep what was typed so far.
                        renameInputRef.current?.focus();
                        return;
                      }
                      setRenameDraft(activeSession.title);
                      setRenaming(true);
                    }}
                  />
                  <DockAction
                    icon="pin"
                    label={activeSession.pinned ? "Unpin" : "Pin"}
                    isOn={activeSession.pinned}
                    disabled={isScopeArchived || isUpdatePendingForActive}
                    onClick={() => {
                      updateSessionMutation.mutate({
                        epoch: interactionEpochRef.current,
                        requestOrgId: orgId ?? null,
                        sessionId: activeSession.id,
                        pinned: !activeSession.pinned,
                      });
                    }}
                  />
                  {activeSession.status === "active" && !isScopeArchived ? (
                    <div className="chat-snooze-wrap" ref={snoozeWrapRef}>
                      <DockAction
                        icon="snooze"
                        label={isSnoozed ? "Snoozed" : "Snooze"}
                        isOn={isSnoozed}
                        aria-haspopup="menu"
                        aria-expanded={snoozeMenuOpen}
                        disabled={isUpdatePendingForActive}
                        onClick={() => {
                          setCustomSnoozeError(null);
                          setCustomSnoozeDraft(defaultCustomSnoozeInputValue());
                          setSnoozeMenuOpen((open) => !open);
                        }}
                      />
                      {snoozeMenuOpen ? (
                        <div
                          className="chat-snooze-menu"
                          role="menu"
                          aria-label="Snooze thread"
                        >
                          <button
                            type="button"
                            role="menuitem"
                            className="chat-snooze-item"
                            onClick={() => applySnooze("1h")}
                          >
                            1 hour
                          </button>
                          <button
                            type="button"
                            role="menuitem"
                            className="chat-snooze-item"
                            onClick={() => applySnooze("4h")}
                          >
                            4 hours
                          </button>
                          <button
                            type="button"
                            role="menuitem"
                            className="chat-snooze-item"
                            onClick={() => applySnooze("tomorrow")}
                          >
                            Tomorrow (9:00 AM)
                          </button>
                          <div className="chat-menu-divider" role="separator" />
                          <form
                            className="chat-snooze-custom-form"
                            onSubmit={applyCustomSnooze}
                          >
                            <label
                              htmlFor={`${headingId}-custom-snooze`}
                              className="chat-snooze-custom-label"
                            >
                              Custom time
                            </label>
                            <input
                              id={`${headingId}-custom-snooze`}
                              type="datetime-local"
                              className="field-input inbox-field-control chat-snooze-custom-input"
                              value={customSnoozeDraft}
                              onChange={(e) => {
                                setCustomSnoozeDraft(e.target.value);
                                setCustomSnoozeError(null);
                              }}
                            />
                            {customSnoozeError ? (
                              <div className="form-error" role="alert">
                                {customSnoozeError}
                              </div>
                            ) : null}
                            <button
                              type="submit"
                              className="inbox-btn inbox-btn-primary roster-btn-sm"
                              disabled={isUpdatePendingForActive}
                            >
                              Set Snooze
                            </button>
                          </form>
                          {isSnoozed ? (
                            <>
                              <div
                                className="chat-menu-divider"
                                role="separator"
                              />
                              <button
                                type="button"
                                role="menuitem"
                                className="chat-snooze-item is-clear"
                                onClick={clearSnooze}
                              >
                                Clear snooze
                              </button>
                            </>
                          ) : null}
                        </div>
                      ) : null}
                    </div>
                  ) : null}
                  <DockAction
                    icon={isSessionArchived ? "restore" : "archive"}
                    label={isSessionArchived ? "Restore" : "Archive"}
                    disabled={
                      isUpdatePendingForActive ||
                      isTurnBusy ||
                      (isScopeArchived && activeSession.status === "archived")
                    }
                    onClick={() => {
                      updateSessionMutation.mutate({
                        epoch: interactionEpochRef.current,
                        requestOrgId: orgId ?? null,
                        sessionId: activeSession.id,
                        status:
                          activeSession.status === "archived"
                            ? "active"
                            : "archived",
                      });
                    }}
                  />
                </div>
              </div>
            </>
          ) : activeSessionId && detailQuery.isLoading ? (
            <div className="agent-chat-empty-state" role="status">
              <p className="agent-chat-empty-sub">Loading chat session...</p>
            </div>
          ) : activeSessionId && detailQuery.isError ? (
            <div className="agent-chat-empty-state">
              <h3 className="agent-chat-empty-title">
                Unable to load chat session
              </h3>
              <div className="form-error" role="alert">
                {detailQuery.error instanceof ApiError
                  ? detailQuery.error.message
                  : "Failed to load selected chat thread."}
              </div>
              <button
                type="button"
                className="inbox-btn roster-btn-sm"
                onClick={() => void detailQuery.refetch()}
              >
                Retry
              </button>
            </div>
          ) : (
            <div className="agent-chat-empty-state">
              <h3 className="agent-chat-empty-title">
                No chat session selected
              </h3>
              <p className="agent-chat-empty-sub">
                {isScopeArchived
                  ? "This product is archived and has no active chat sessions."
                  : selectableAgents.length === 0
                    ? "No active attached agent is available to start a new chat."
                    : "Start a persistent conversation with any attached roster agent."}
              </p>
              {!isScopeArchived && selectableAgents.length > 0 ? (
                <button
                  type="button"
                  className="header-action is-primary"
                  onClick={openNewChatForm}
                >
                  + New Chat
                </button>
              ) : null}
            </div>
          )}
        </div>
      </div>
    </div>
  );

  if (variant === "embedded") {
    return (
      <section
        className="agent-chat-embedded"
        aria-labelledby={hideSessionRail ? undefined : headingId}
        aria-label={hideSessionRail ? "Chat thread panel" : undefined}
      >
        {panelBody}
      </section>
    );
  }

  return (
    <div
      className="prod-drawer-backdrop"
      role="presentation"
      onClick={(e) => {
        if (e.target === e.currentTarget && onClose) {
          onClose();
        }
      }}
    >
      <aside
        ref={drawerRef}
        className="agent-chat-drawer"
        role="dialog"
        aria-modal="true"
        aria-labelledby={hideSessionRail ? undefined : headingId}
        aria-label={hideSessionRail ? "Chat thread panel" : undefined}
      >
        {panelBody}
      </aside>
    </div>
  );
}
