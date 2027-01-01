import type {
  AgentChatEventItem,
  AgentChatMessageItem,
  AgentChatSessionSummary,
  AgentChatTurnItem,
  AgentQuestionItem,
  AgentQuestionStatus,
  ChatAutonomyMode,
  ChatContextUsage,
  ChatSubAgentItem,
  ChatSubAgentStatus,
  ChatTurnStatus,
  OrgChatStreamEvent,
  RuntimeKind,
} from "../types";

export const CHAT_AUTONOMY_MODES: readonly {
  value: ChatAutonomyMode;
  label: string;
  shortLabel: string;
  rank: number;
  description: string;
}[] = [
  {
    value: "plan_read_only",
    label: "Plan / Read-Only",
    shortLabel: "Read-Only",
    rank: 0,
    description:
      "Inspect code and discuss plans without modifying files or running mutating tools.",
  },
  {
    value: "approval_required",
    label: "Approval-Required",
    shortLabel: "Approval-Required",
    rank: 1,
    description:
      "Allow safe read-only inspection; pause for approval before edits, mutating commands, or repository actions.",
  },
  {
    value: "auto_edit",
    label: "Auto-Edit",
    shortLabel: "Auto-Edit",
    rank: 2,
    description:
      "Auto-approve edits and commands confined to the workspace; prompt for outside-workspace or privileged actions.",
  },
  {
    value: "auto_approve",
    label: "Auto-Approve",
    shortLabel: "Auto-Approve",
    rank: 3,
    description:
      "Run workspace-scoped edits and commands automatically without prompts (Codex only).",
  },
  {
    value: "full_access",
    label: "Full Access",
    shortLabel: "Full Access",
    rank: 4,
    description:
      "Allow all edits and tool executions automatically without approval prompts up to Product safety policy ceilings.",
  },
];

export function supportsAutoApproveForRuntime(
  runtime: RuntimeKind | undefined,
): boolean {
  return runtime === "codex";
}

export function getSupportedAutonomyModes(
  runtime: RuntimeKind | undefined,
): typeof CHAT_AUTONOMY_MODES {
  if (runtime === undefined || supportsAutoApproveForRuntime(runtime)) {
    return CHAT_AUTONOMY_MODES;
  }
  return CHAT_AUTONOMY_MODES.filter((opt) => opt.value !== "auto_approve");
}

export function formatAutonomyModeLabel(
  mode: ChatAutonomyMode | undefined,
): string {
  switch (mode) {
    case "plan_read_only":
      return "Plan / Read-Only";
    case "approval_required":
      return "Approval-Required";
    case "auto_edit":
      return "Auto-Edit";
    case "auto_approve":
      return "Auto-Approve";
    case "full_access":
      return "Full Access";
    default:
      return "Approval-Required";
  }
}

export function autonomyModeRank(mode: ChatAutonomyMode | undefined): number {
  switch (mode) {
    case "plan_read_only":
      return 0;
    case "auto_edit":
      return 2;
    case "auto_approve":
      return 3;
    case "full_access":
      return 4;
    case "approval_required":
    default:
      return 1;
  }
}

/**
 * Returns the monotonic step-down options allowed for a chat session override given
 * the target agent's hired `chat_autonomy_mode` and harness runtime (a session can narrow
 * or match, never escalate, and never select harness-unsupported modes).
 */
export function allowedAutonomyStepDownOptions(
  agentMode: ChatAutonomyMode | undefined,
  runtime?: RuntimeKind,
): typeof CHAT_AUTONOMY_MODES {
  const maxRank = autonomyModeRank(agentMode);
  return getSupportedAutonomyModes(runtime).filter(
    (opt) => opt.rank <= maxRank,
  );
}

export type SnoozePreset = "1h" | "4h" | "tomorrow";

export function computeSnoozeUntilIso(
  preset: SnoozePreset,
  now: Date = new Date(),
): string {
  const target = new Date(now.getTime());
  if (preset === "1h") {
    target.setTime(target.getTime() + 60 * 60 * 1000);
  } else if (preset === "4h") {
    target.setTime(target.getTime() + 4 * 60 * 60 * 1000);
  } else {
    target.setDate(target.getDate() + 1);
    target.setHours(9, 0, 0, 0);
  }
  return target.toISOString();
}

export function formatLocalDatetimeInputValue(date: Date): string {
  const pad = (n: number) => String(n).padStart(2, "0");
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(date.getHours())}:${pad(date.getMinutes())}`;
}

export function defaultCustomSnoozeInputValue(now: Date = new Date()): string {
  return formatLocalDatetimeInputValue(
    new Date(now.getTime() + 2 * 60 * 60 * 1000),
  );
}

/**
 * Parses a `<input type="datetime-local">` value and validates that it is strictly in the future.
 */
export function parseCustomSnoozeIso(
  rawValue: string,
  now: Date = new Date(),
): { ok: true; iso: string } | { ok: false; error: string } {
  const trimmed = rawValue.trim();
  if (!trimmed) {
    return { ok: false, error: "Choose a date and time to snooze until." };
  }
  const parsed = new Date(trimmed);
  const ts = parsed.getTime();
  if (Number.isNaN(ts)) {
    return { ok: false, error: "Enter a valid date and time." };
  }
  if (ts <= now.getTime()) {
    return { ok: false, error: "Custom snooze time must be in the future." };
  }
  return { ok: true, iso: parsed.toISOString() };
}

export type ChatHubBucket =
  | "all"
  | "attention"
  | "pinned"
  | "active"
  | "snoozed"
  | "archived";

export function isSessionSnoozed(
  session: AgentChatSessionSummary,
  nowMs: number = Date.now(),
): boolean {
  if (session.status !== "active" || !session.snoozed_until) {
    return false;
  }
  const ts = Date.parse(session.snoozed_until);
  return !Number.isNaN(ts) && ts > nowMs;
}

export function getSessionUnreadCount(
  session: AgentChatSessionSummary,
): number {
  if (typeof session.unread_count === "number" && session.unread_count >= 0) {
    return session.unread_count;
  }
  const latest = session.latest_event_seq ?? 0;
  const read = session.last_read_seq ?? 0;
  return Math.max(0, latest - read);
}

/** The owner has something to answer or approve in this thread. */
export function sessionNeedsInput(session: {
  pending_approval_count?: number;
  pending_question_count?: number;
}): boolean {
  return (
    (session.pending_approval_count ?? 0) > 0 ||
    (session.pending_question_count ?? 0) > 0
  );
}

export function isSessionAttentionOrUnread(
  session: AgentChatSessionSummary,
  nowMs: number = Date.now(),
): boolean {
  if (session.status !== "active" || isSessionSnoozed(session, nowMs)) {
    return false;
  }
  return (
    Boolean(session.needs_attention) ||
    sessionNeedsInput(session) ||
    getSessionUnreadCount(session) > 0
  );
}

export function classifySessionBucket(
  session: AgentChatSessionSummary,
  nowMs: number = Date.now(),
): Exclude<ChatHubBucket, "all"> {
  if (session.status === "archived") {
    return "archived";
  }
  if (isSessionSnoozed(session, nowMs)) {
    return "snoozed";
  }
  if (isSessionAttentionOrUnread(session, nowMs)) {
    return "attention";
  }
  if (session.pinned) {
    return "pinned";
  }
  return "active";
}

/**
 * Monotonically merges an incoming `OrgChatStreamEvent` with a prior cached stream event
 * for the same session using strict sequence ordering and strict timestamp tie-breaking.
 * An older-seq event can never overwrite `needs_attention` or `snoozed_until`.
 */
export function mergeOrgStreamEvent(
  prev: OrgChatStreamEvent | undefined,
  next: OrgChatStreamEvent,
): OrgChatStreamEvent {
  if (!prev) {
    return next;
  }
  const prevTs = Date.parse(prev.timestamp);
  const nextTs = Date.parse(next.timestamp);
  const nextSeq = Math.max(prev.latest_event_seq, next.latest_event_seq);
  const nextRead = Math.max(prev.last_read_seq, next.last_read_seq);
  const nextRegressesSeq =
    next.latest_event_seq < prev.latest_event_seq ||
    next.last_read_seq < prev.last_read_seq;
  const nextAdvancesSeq =
    !nextRegressesSeq &&
    (next.latest_event_seq > prev.latest_event_seq ||
      next.last_read_seq > prev.last_read_seq);
  const equalSeq =
    next.latest_event_seq === prev.latest_event_seq &&
    next.last_read_seq === prev.last_read_seq;
  const nextStrictlyNewerTs =
    !Number.isNaN(nextTs) && (Number.isNaN(prevTs) || nextTs > prevTs);

  if (nextAdvancesSeq || (equalSeq && nextStrictlyNewerTs)) {
    const unread = Math.max(0, nextSeq - nextRead);
    return {
      ...next,
      latest_event_seq: nextSeq,
      last_read_seq: nextRead,
      unread_count: unread,
    };
  }

  // If `next` advances one sequence while regressing the other (out-of-order mix),
  // preserve `prev`'s metadata while monotonically advancing both cursors.
  if (
    next.latest_event_seq > prev.latest_event_seq ||
    next.last_read_seq > prev.last_read_seq
  ) {
    return {
      ...prev,
      latest_event_seq: nextSeq,
      last_read_seq: nextRead,
      unread_count: Math.max(0, nextSeq - nextRead),
    };
  }

  return prev;
}

/**
 * Monotonically reconciles a live `OrgChatStreamEvent` onto a fetched `AgentChatSessionSummary`
 * using strict sequence ordering and timestamp guards (never local wall clock).
 */
export function reconcileOrgChatEvent(
  session: AgentChatSessionSummary,
  event: OrgChatStreamEvent | undefined,
): AgentChatSessionSummary {
  if (!event || session.id !== event.session_id) {
    return session;
  }
  const baseLatest = session.latest_event_seq ?? 0;
  const baseRead = session.last_read_seq ?? 0;
  const baseUpdatedMs = Date.parse(session.updated_at);
  const eventTsMs = Date.parse(event.timestamp);

  const eventRegressesSeq =
    event.latest_event_seq < baseLatest || event.last_read_seq < baseRead;
  const eventAdvancesSeq =
    !eventRegressesSeq &&
    (event.latest_event_seq > baseLatest || event.last_read_seq > baseRead);
  const equalSeq =
    event.latest_event_seq === baseLatest && event.last_read_seq === baseRead;
  const tsAtLeastAsFresh =
    !Number.isNaN(eventTsMs) &&
    (Number.isNaN(baseUpdatedMs) || eventTsMs >= baseUpdatedMs);
  const tsStrictlyNewer =
    !Number.isNaN(eventTsMs) &&
    (Number.isNaN(baseUpdatedMs) || eventTsMs > baseUpdatedMs);

  const mergedLatest = Math.max(baseLatest, event.latest_event_seq);
  const mergedRead = Math.max(baseRead, event.last_read_seq);
  const unreadCount = Math.max(0, mergedLatest - mergedRead);

  if (eventAdvancesSeq) {
    return {
      ...session,
      latest_event_seq: mergedLatest,
      last_read_seq: mergedRead,
      unread_count: unreadCount,
      needs_attention: tsAtLeastAsFresh
        ? event.needs_attention
        : session.needs_attention,
      pending_approval_count: tsAtLeastAsFresh
        ? (event.pending_approval_count ?? session.pending_approval_count ?? 0)
        : (session.pending_approval_count ?? 0),
      pending_question_count: tsAtLeastAsFresh
        ? (event.pending_question_count ?? session.pending_question_count ?? 0)
        : (session.pending_question_count ?? 0),
      snoozed_until: tsAtLeastAsFresh
        ? event.snoozed_until
        : session.snoozed_until,
    };
  }

  if (equalSeq && tsStrictlyNewer) {
    return {
      ...session,
      latest_event_seq: mergedLatest,
      last_read_seq: mergedRead,
      unread_count: unreadCount,
      needs_attention: event.needs_attention,
      pending_approval_count:
        event.pending_approval_count ?? session.pending_approval_count ?? 0,
      pending_question_count:
        event.pending_question_count ?? session.pending_question_count ?? 0,
      snoozed_until: event.snoozed_until,
    };
  }

  // Split sequence advancement (one cursor newer, other regressed): monotonically advance cursors only.
  if (event.latest_event_seq > baseLatest || event.last_read_seq > baseRead) {
    return {
      ...session,
      latest_event_seq: mergedLatest,
      last_read_seq: mergedRead,
      unread_count: unreadCount,
    };
  }

  return session;
}

/**
 * Monotonically merges an HTTP session mutation/read response onto a cached
 * `AgentChatSessionSummary`, preserving higher `latest_event_seq` / `last_read_seq`
 * cursors, fresher metadata (`updated_at` / sequence tie-break), and `needs_attention`
 * symmetrically across sequence/timestamp skew.
 */
export function mergeSessionSummary(
  prev: AgentChatSessionSummary,
  incoming: AgentChatSessionSummary,
): AgentChatSessionSummary {
  const prevLatest = prev.latest_event_seq ?? 0;
  const incLatest = incoming.latest_event_seq ?? 0;
  const prevRead = prev.last_read_seq ?? 0;
  const incRead = incoming.last_read_seq ?? 0;
  const nextLatest = Math.max(prevLatest, incLatest);
  const nextRead = Math.max(prevRead, incRead);
  const nextUnread = Math.max(0, nextLatest - nextRead);
  const prevUpdatedMs = Date.parse(prev.updated_at);
  const incUpdatedMs = Date.parse(incoming.updated_at);
  const prevMetaIsNewer =
    !Number.isNaN(prevUpdatedMs) &&
    (Number.isNaN(incUpdatedMs) || prevUpdatedMs > incUpdatedMs);
  const incMetaIsNewer =
    !Number.isNaN(incUpdatedMs) &&
    (Number.isNaN(prevUpdatedMs) || incUpdatedMs > prevUpdatedMs);
  const prevSeqAhead = prevLatest > incLatest || prevRead > incRead;
  const prevIsFresher = prevMetaIsNewer || (!incMetaIsNewer && prevSeqAhead);
  const base = prevIsFresher ? prev : incoming;
  const isSkewed =
    (prevIsFresher && incLatest > prevLatest) ||
    (!prevIsFresher && prevLatest > incLatest);

  const mergePendingCount = (prevCount = 0, incomingCount = 0) =>
    isSkewed
      ? Math.max(prevCount, incomingCount)
      : prevIsFresher
        ? prevCount
        : incomingCount;
  const pendingCounts = {
    pending_approval_count: mergePendingCount(
      prev.pending_approval_count,
      incoming.pending_approval_count,
    ),
    pending_question_count: mergePendingCount(
      prev.pending_question_count,
      incoming.pending_question_count,
    ),
  };

  const baseAttention = isSkewed
    ? Boolean(prev.needs_attention) || Boolean(incoming.needs_attention)
    : prevIsFresher
      ? prev.needs_attention
      : incoming.needs_attention;
  const nextAttention = sessionNeedsInput(pendingCounts) ? true : baseAttention;

  return {
    ...base,
    latest_event_seq: nextLatest,
    last_read_seq: nextRead,
    unread_count: nextUnread,
    needs_attention: nextAttention,
    ...pendingCounts,
  };
}

/**
 * Formats a token count compactly for the composer context window meter (`84k`, `1.2M`, `950`).
 */
export function formatCompactTokens(tokens: number): string {
  if (!Number.isFinite(tokens) || tokens <= 0) return "0";
  if (tokens >= 1_000_000) {
    return `${(tokens / 1_000_000).toFixed(1).replace(/\.0$/, "")}M`;
  }
  if (tokens >= 1_000) {
    return `${Math.round(tokens / 1_000)}k`;
  }
  return String(Math.round(tokens));
}

/**
 * Formats a compact elapsed time token (`now`, `2m`, `12m`, `1h`, `3d`, `2w`) for sidebar rows.
 */
export function formatCompactElapsed(
  iso: string | undefined,
  nowMs: number = Date.now(),
): string {
  if (!iso) return "";
  const ts = Date.parse(iso);
  if (Number.isNaN(ts)) return "";
  const diffSecs = Math.max(0, Math.floor((nowMs - ts) / 1000));
  if (diffSecs < 60) return "now";
  const mins = Math.floor(diffSecs / 60);
  if (mins < 60) return `${mins}m`;
  const hrs = Math.floor(mins / 60);
  if (hrs < 24) return `${hrs}h`;
  const days = Math.floor(hrs / 24);
  if (days < 14) return `${days}d`;
  const weeks = Math.floor(days / 7);
  return `${weeks}w`;
}

export type DerivedTurnStatus = ChatTurnStatus | "awaiting_approval";

export function isTerminalTurnStatus(status: DerivedTurnStatus | undefined): boolean {
  return (
    status === "completed" ||
    status === "interrupted" ||
    status === "failed" ||
    status === "unavailable"
  );
}

export type ChatToolCallKind = "reasoning" | "command" | "file_edit" | "tool";

const HIDDEN_TOOL_MESSAGE_WRAPPERS = new Set([
  "usermessage",
  "agentmessage",
  "assistantmessage",
]);

const REASONING_TOOL_NAMES = new Set([
  "reasoning",
  "thinking",
  "thought",
  "reasoningitem",
  "thinkingblock",
  "agentreasoning",
]);

const COMMAND_TOOL_NAMES = new Set([
  "commandexecution",
  "execcommand",
  "runcommand",
  "runshell",
  "shell",
  "bash",
  "terminal",
  "executecommand",
  "localcommand",
]);

const FILE_EDIT_TOOL_NAMES = new Set([
  "filechange",
  "applypatch",
  "editfile",
  "writefile",
  "createfile",
  "deletefile",
  "patchfile",
  "multiedit",
  "strreplace",
  "replacefilecontent",
]);

const HUMANIZED_TOOL_LABELS: Record<string, string> = {
  mcptoolcall: "MCP Tool",
  websearch: "Web Search",
  webfetch: "Web Fetch",
  fetchurl: "Web Fetch",
  readfile: "Read File",
  viewfile: "Read File",
  listfiles: "List Files",
  listdir: "List Files",
  findbyname: "List Files",
  glob: "List Files",
  grep: "Search",
  grepsearch: "Search",
  searchfiles: "Search",
  codesearch: "Search",
};

function normalizeToolNameKey(toolName: string): string {
  return toolName.trim().toLowerCase().replace(/[\s_-]+/g, "");
}

/**
 * Returns true for internal harness message wrapper events (`userMessage`,
 * `agentMessage`, `assistantMessage`, etc.) that should never appear as tool cards.
 */
export function isHiddenToolMessageWrapper(toolName: string): boolean {
  return HIDDEN_TOOL_MESSAGE_WRAPPERS.has(normalizeToolNameKey(toolName));
}

/**
 * The exact MCP tool name without the wrapper a harness put around it: `MCP Tool x`,
 * `MCP: x`, `mcp__server__x`. Dispatch's own tools drop the server; others keep it as
 * `server:tool`. Names without a wrapper are returned as they are.
 */
export function stripMcpToolWrapper(toolName: string): string {
  const name = toolName
    .trim()
    .replace(/^mcp(?:[ _]tool(?:\s*[:/-]\s*|\s+)|:\s*)(?=\S+$)/i, "")
    .replace(/^mcp__(.+?)__(?=.)/i, "$1:");
  // `dispatch-` only counts before a bare tool name, not in another server's name.
  return name.replace(/^dispatch(?:[:/](?=.)|-(?=\w+$))/i, "");
}

/** Whether a label is a code identifier, such as `open_agent_room` or `server:tool`. */
export function isToolIdentifier(displayName: string): boolean {
  return /^\S*[_:]\S*$/.test(displayName);
}

/**
 * Classifies a real tool/reasoning event into a semantic kind and clean display label.
 */
export function classifyToolCall(toolName: string): {
  kind: ChatToolCallKind;
  displayName: string;
} {
  const trimmed = toolName.trim();
  const normalized = normalizeToolNameKey(trimmed);
  if (REASONING_TOOL_NAMES.has(normalized)) {
    return { kind: "reasoning", displayName: "Reasoning" };
  }
  if (COMMAND_TOOL_NAMES.has(normalized)) {
    return { kind: "command", displayName: "Command" };
  }
  if (FILE_EDIT_TOOL_NAMES.has(normalized)) {
    return { kind: "file_edit", displayName: "File Edit" };
  }
  const knownLabel = HUMANIZED_TOOL_LABELS[normalized];
  if (knownLabel) {
    return { kind: "tool", displayName: knownLabel };
  }
  return { kind: "tool", displayName: stripMcpToolWrapper(trimmed) || "Tool" };
}

export interface ChatToolCallCardState {
  key: string;
  callId: string;
  turnId?: string;
  seq: number;
  toolName: string;
  kind: ChatToolCallKind;
  displayName: string;
  status: "running" | "succeeded" | "failed";
  startedSummary?: string;
  completedSummary?: string;
  createdAt: string;
  completedAt?: string;
}

export interface ChatApprovalCardState {
  key: string;
  decisionCardId?: string;
  turnId?: string;
  seq: number;
  action: string;
  summary: string;
  repository?: string;
  status: "pending" | "approved" | "rejected";
  resolution?: string;
  reason?: string;
  createdAt: string;
}

export interface ChatCheckpointInfo {
  turnId: string;
  checkpointRef: string;
  commitSha?: string;
  summary?: string;
}

export interface CommsRoomOpenedCardState {
  roomId: string;
  title: string;
  topic?: string;
  participantAgentIds: string[];
  seq: number;
  turnId?: string;
  createdAt: string;
}

/** An agent room opened from this thread that has since reported back. */
export interface CommsRoomClosedCardState {
  roomId: string;
  title: string;
  summary?: string;
  closedByAgentName?: string;
  seq: number;
  createdAt: string;
}

export interface DerivedChatRuntimeState {
  turnStatuses: Map<string, DerivedTurnStatus>;
  streamingTextByTurn: Map<string, string>;
  finalTextByTurn: Map<string, string>;
  errorByTurn: Map<string, string>;
  toolCalls: ChatToolCallCardState[];
  approvals: ChatApprovalCardState[];
  checkpointsByTurn: Map<string, ChatCheckpointInfo>;
  /** Rooms still open; a closed room is only listed in `commsRoomsClosed`. */
  commsRoomsOpened: CommsRoomOpenedCardState[];
  commsRoomsClosed: CommsRoomClosedCardState[];
  /** Latest status the event stream reported for each inline question. */
  questionStatuses: Map<string, AgentQuestionStatus>;
  activeTurn: {
    id: string;
    turnSeq: number;
    status: DerivedTurnStatus;
  } | null;
  queuedTurns: AgentChatTurnItem[];
  latestEventSeq: number;
  contextUsage: ChatContextUsage | null;
  subAgents: ChatSubAgentItem[];
}

export type ChatTranscriptEntry =
  | { kind: "message"; message: AgentChatMessageItem }
  | { kind: "question"; question: AgentQuestionItem }
  | { kind: "room_closed"; room: CommsRoomClosedCardState };

/**
 * Messages in `seq` order, with questions and room outcomes placed by time after the
 * messages that preceded them. While older messages are still unloaded, cards from
 * before the loaded window wait with them, except a question that is unanswered or
 * linked to.
 */
export function buildChatTranscript({
  messages,
  questions,
  closedRooms,
  hasOlderMessages,
  linkedQuestionId,
}: {
  messages: readonly AgentChatMessageItem[];
  questions: readonly AgentQuestionItem[];
  closedRooms: readonly CommsRoomClosedCardState[];
  hasOlderMessages: boolean;
  linkedQuestionId?: string | null;
}): ChatTranscriptEntry[] {
  const parseTime = (iso: string, fallback: number) => {
    const ts = Date.parse(iso);
    return Number.isNaN(ts) ? fallback : ts;
  };
  const windowStart =
    hasOlderMessages && messages[0]
      ? parseTime(messages[0].created_at, Number.NEGATIVE_INFINITY)
      : Number.NEGATIVE_INFINITY;

  const cards: { at: number; entry: ChatTranscriptEntry }[] = [];
  for (const question of questions) {
    const at = parseTime(question.created_at, Number.POSITIVE_INFINITY);
    if (
      at >= windowStart ||
      question.status === "pending" ||
      question.id === linkedQuestionId
    ) {
      cards.push({ at, entry: { kind: "question", question } });
    }
  }
  for (const room of closedRooms) {
    const at = parseTime(room.createdAt, Number.POSITIVE_INFINITY);
    if (at >= windowStart) {
      cards.push({ at, entry: { kind: "room_closed", room } });
    }
  }
  cards.sort((a, b) => a.at - b.at);

  const timeline: ChatTranscriptEntry[] = [];
  let nextCard = 0;
  for (const message of messages) {
    const messageAt = parseTime(message.created_at, Number.NEGATIVE_INFINITY);
    while (nextCard < cards.length && cards[nextCard]!.at < messageAt) {
      timeline.push(cards[nextCard]!.entry);
      nextCard += 1;
    }
    timeline.push({ kind: "message", message });
  }
  for (const { entry } of cards.slice(nextCard)) timeline.push(entry);
  return timeline;
}

/**
 * The server wakes the agent with an owner-role message once a room it opened closes.
 * The owner never typed it, so it must not be shown as theirs.
 */
export function isRoomBridgeMessage(message: AgentChatMessageItem): boolean {
  return (
    message.role === "owner" && message.content.startsWith("[System Bridge:")
  );
}

function asRecord(value: unknown): Record<string, unknown> {
  if (typeof value === "object" && value !== null && !Array.isArray(value)) {
    return value as Record<string, unknown>;
  }
  return {};
}

function asString(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function asTrimmedString(value: unknown): string | undefined {
  const trimmed = asString(value)?.trim();
  return trimmed ? trimmed : undefined;
}

function asBool(value: unknown): boolean | undefined {
  return typeof value === "boolean" ? value : undefined;
}

function asFiniteNumber(value: unknown): number | undefined {
  return typeof value === "number" && Number.isFinite(value)
    ? value
    : undefined;
}

// Session snapshots keep only the latest summary. Recover earlier task and
// result text from the selected sub-agent's ordered event history when available.
export function subAgentDetails(
  agent: ChatSubAgentItem,
  events: AgentChatEventItem[],
) {
  const targetId = agent.id.trim();
  let runtime: string | undefined;
  let model: string | undefined;
  let prompt: string | undefined;
  let task: string | undefined;
  let output: string | undefined;
  for (const event of events) {
    if (event.event_type !== "sub_agent_updated") continue;
    const payload = asRecord(event.payload);
    if (asTrimmedString(payload.sub_agent_id) !== targetId) continue;
    runtime = asTrimmedString(payload.runtime_kind) ?? runtime;
    model = asTrimmedString(payload.model) ?? model;
    prompt = asTrimmedString(payload.prompt) ?? prompt;
    const summary = asTrimmedString(payload.summary);
    const rawStatus = asTrimmedString(payload.status) ?? "running";
    const status: ChatSubAgentStatus =
      rawStatus === "completed"
        ? "completed"
        : rawStatus === "failed"
          ? "failed"
          : "running";
    if (status === "running" && summary) task ??= summary;
    const terminal = status === "completed" || status === "failed";
    output =
      asTrimmedString(payload.output) ??
      (terminal ? summary : undefined) ??
      output;
  }
  return { runtime, model, task: prompt ?? task, output };
}

export function deriveChatRuntimeState(
  turns: readonly AgentChatTurnItem[],
  events: readonly AgentChatEventItem[],
  initialTelemetry?: {
    asOfSeq?: number;
    contextUsageAsOfSeq?: number;
    contextUsage?: ChatContextUsage | null;
    subAgents?: readonly ChatSubAgentItem[];
  },
): DerivedChatRuntimeState {
  const turnStatuses = new Map<string, DerivedTurnStatus>();
  const streamingTextByTurn = new Map<string, string>();
  const finalTextByTurn = new Map<string, string>();
  const errorByTurn = new Map<string, string>();
  const checkpointsByTurn = new Map<string, ChatCheckpointInfo>();

  const sortedTurns = [...turns].sort((a, b) => a.turn_seq - b.turn_seq);
  for (const turn of sortedTurns) {
    turnStatuses.set(turn.id, turn.status);
    if (turn.checkpoint_ref) {
      checkpointsByTurn.set(turn.id, {
        turnId: turn.id,
        checkpointRef: turn.checkpoint_ref,
      });
    }
    if (turn.error_summary) {
      errorByTurn.set(turn.id, turn.error_summary);
    }
  }

  // Deduplicate events by monotonic `seq` before folding state so duplicate deliveries
  // never double-append `delta_text` or duplicate cards.
  const eventsBySeq = new Map<number, AgentChatEventItem>();
  for (const ev of events) {
    if (!eventsBySeq.has(ev.seq)) {
      eventsBySeq.set(ev.seq, ev);
    }
  }
  const sortedEvents = Array.from(eventsBySeq.values()).sort(
    (a, b) => a.seq - b.seq,
  );

  const toolCallsByKey = new Map<string, ChatToolCallCardState>();
  const toolCallOrder: string[] = [];
  const ignoredToolCallKeys = new Set<string>();
  const approvalsByKey = new Map<string, ChatApprovalCardState>();
  const approvalOrder: string[] = [];
  const commsRoomsById = new Map<string, CommsRoomOpenedCardState>();
  const commsRoomOrder: string[] = [];
  const commsRoomsClosedById = new Map<string, CommsRoomClosedCardState>();
  const questionStatuses = new Map<string, AgentQuestionStatus>();

  const telemetryAsOfSeq =
    initialTelemetry?.asOfSeq !== undefined &&
    Number.isFinite(initialTelemetry.asOfSeq)
      ? initialTelemetry.asOfSeq
      : null;
  const contextUsageAsOfSeq =
    initialTelemetry?.contextUsageAsOfSeq !== undefined &&
    Number.isFinite(initialTelemetry.contextUsageAsOfSeq)
      ? initialTelemetry.contextUsageAsOfSeq
      : telemetryAsOfSeq;

  let contextUsage: ChatContextUsage | null =
    initialTelemetry?.contextUsage ?? null;
  const subAgentsById = new Map<string, ChatSubAgentItem>();
  const subAgentOrder: string[] = [];
  for (const sa of initialTelemetry?.subAgents ?? []) {
    subAgentOrder.push(sa.id);
    subAgentsById.set(sa.id, sa);
  }

  let latestEventSeq = 0;

  for (const ev of sortedEvents) {
    if (ev.seq > latestEventSeq) {
      latestEventSeq = ev.seq;
    }
    const payload = asRecord(ev.payload);
    const kind = ev.event_type || asString(payload.event_type) || "";
    const turnId = ev.turn_id;

    switch (kind) {
      case "turn_started": {
        if (turnId) {
          const current = turnStatuses.get(turnId);
          if (!current || current === "queued") {
            turnStatuses.set(turnId, "running");
          }
        }
        break;
      }
      case "delta_text": {
        const delta = asString(payload.delta) ?? "";
        if (turnId && delta) {
          const prev = streamingTextByTurn.get(turnId) ?? "";
          streamingTextByTurn.set(turnId, prev + delta);
          const current = turnStatuses.get(turnId);
          if (!current || current === "queued") {
            turnStatuses.set(turnId, "running");
          }
        }
        break;
      }
      case "tool_call_started": {
        const callId = asString(payload.call_id) ?? `call_${ev.seq}`;
        const toolName = asString(payload.tool_name) ?? "tool";
        const key = `${turnId ?? "session"}:${callId}`;
        if (isHiddenToolMessageWrapper(toolName)) {
          ignoredToolCallKeys.add(key);
          break;
        }
        const summary = asString(payload.summary);
        const { kind: toolKind, displayName } = classifyToolCall(toolName);
        if (!toolCallsByKey.has(key)) {
          toolCallOrder.push(key);
        }
        toolCallsByKey.set(key, {
          key,
          callId,
          turnId,
          seq: ev.seq,
          toolName,
          kind: toolKind,
          displayName,
          status: "running",
          startedSummary: summary,
          createdAt: ev.created_at,
        });
        break;
      }
      case "tool_call_completed": {
        const callId = asString(payload.call_id) ?? `call_${ev.seq}`;
        const rawToolName = asString(payload.tool_name);
        const key = `${turnId ?? "session"}:${callId}`;
        if (
          (rawToolName && isHiddenToolMessageWrapper(rawToolName)) ||
          ignoredToolCallKeys.has(key)
        ) {
          toolCallsByKey.delete(key);
          ignoredToolCallKeys.add(key);
          break;
        }
        const existing = toolCallsByKey.get(key);
        const toolName = rawToolName || existing?.toolName || "tool";
        const { kind: toolKind, displayName } = classifyToolCall(toolName);
        const succeeded = asBool(payload.succeeded) ?? true;
        const summary = asString(payload.summary);
        if (!existing) {
          toolCallOrder.push(key);
          toolCallsByKey.set(key, {
            key,
            callId,
            turnId,
            seq: ev.seq,
            toolName,
            kind: toolKind,
            displayName,
            status: succeeded ? "succeeded" : "failed",
            completedSummary: summary,
            createdAt: ev.created_at,
            completedAt: ev.created_at,
          });
        } else {
          toolCallsByKey.set(key, {
            ...existing,
            toolName,
            kind: toolKind,
            displayName,
            status: succeeded ? "succeeded" : "failed",
            completedSummary: summary ?? existing.completedSummary,
            completedAt: ev.created_at,
          });
        }
        break;
      }
      case "approval_requested": {
        const decisionCardId = asString(payload.decision_card_id);
        const action = asString(payload.action) ?? "action";
        const summary = asString(payload.summary) ?? "Approval required";
        const repository = asString(payload.repository);
        const key = decisionCardId ?? `approval_${ev.seq}`;
        if (!approvalsByKey.has(key)) {
          approvalOrder.push(key);
        }
        approvalsByKey.set(key, {
          key,
          decisionCardId,
          turnId,
          seq: ev.seq,
          action,
          summary,
          repository,
          status: "pending",
          createdAt: ev.created_at,
        });
        break;
      }
      case "approval_resolved": {
        const decisionCardId = asString(payload.decision_card_id);
        const approved = asBool(payload.approved) ?? false;
        const resolution = asString(payload.resolution);
        const reason = asString(payload.reason);
        const key = decisionCardId ?? `approval_resolved_${ev.seq}`;
        const existing = decisionCardId
          ? approvalsByKey.get(decisionCardId)
          : undefined;
        if (existing) {
          approvalsByKey.set(existing.key, {
            ...existing,
            status: approved ? "approved" : "rejected",
            resolution,
            reason,
          });
        } else if (decisionCardId || !approved) {
          // Without a card, only blocked actions are shown; auto-approvals never asked the owner.
          if (!approvalsByKey.has(key)) {
            approvalOrder.push(key);
          }
          approvalsByKey.set(key, {
            key,
            decisionCardId,
            turnId,
            seq: ev.seq,
            action: resolution ?? "policy_gate",
            summary:
              reason ??
              (approved
                ? "Action approved."
                : "Action blocked by safety policy."),
            status: approved ? "approved" : "rejected",
            resolution,
            reason,
            createdAt: ev.created_at,
          });
        }
        break;
      }
      case "checkpoint_created": {
        const checkpointRef = asString(payload.checkpoint_ref);
        if (turnId && checkpointRef) {
          checkpointsByTurn.set(turnId, {
            turnId,
            checkpointRef,
            commitSha: asString(payload.commit_sha),
            summary: asString(payload.summary),
          });
        }
        break;
      }
      case "turn_completed": {
        if (turnId) {
          turnStatuses.set(turnId, "completed");
          const finalText = asString(payload.final_text);
          if (finalText !== undefined) {
            finalTextByTurn.set(turnId, finalText);
          }
        }
        break;
      }
      case "turn_interrupted": {
        if (turnId) {
          turnStatuses.set(turnId, "interrupted");
          const partial = asString(payload.partial_text);
          if (partial) {
            finalTextByTurn.set(turnId, partial);
          }
        }
        break;
      }
      case "turn_failed": {
        if (turnId) {
          // Preserve durable `unavailable` turn status if already recorded by backend.
          if (turnStatuses.get(turnId) !== "unavailable") {
            turnStatuses.set(turnId, "failed");
          }
          const errMsg = asString(payload.error);
          if (errMsg) {
            errorByTurn.set(turnId, errMsg);
          }
        }
        break;
      }
      case "context_usage_updated": {
        if (contextUsageAsOfSeq !== null && ev.seq <= contextUsageAsOfSeq) {
          break;
        }
        const used = asFiniteNumber(payload.used_tokens);
        const max = asFiniteNumber(payload.max_tokens);
        if (used !== undefined && max !== undefined && max > 0) {
          contextUsage = {
            used_tokens: Math.max(0, Math.round(used)),
            max_tokens: Math.round(max),
            percent_used: Math.min(100, Math.max(0, (used / max) * 100)),
            compacted_at: contextUsage?.compacted_at,
          };
        }
        break;
      }
      case "context_compacted": {
        if (contextUsageAsOfSeq !== null && ev.seq <= contextUsageAsOfSeq) {
          break;
        }
        const used = asFiniteNumber(payload.used_tokens) ?? 0;
        const max = asFiniteNumber(payload.max_tokens) ?? 200_000;
        const safeMax = max > 0 ? Math.round(max) : 200_000;
        contextUsage = {
          used_tokens: Math.max(0, Math.round(used)),
          max_tokens: safeMax,
          percent_used: Math.min(100, Math.max(0, (used / safeMax) * 100)),
          compacted_at: asString(payload.compacted_at) ?? ev.created_at,
        };
        break;
      }
      case "sub_agent_updated": {
        if (telemetryAsOfSeq !== null && ev.seq <= telemetryAsOfSeq) {
          break;
        }
        const id = asString(payload.sub_agent_id)?.trim();
        if (!id) break;
        const role = asString(payload.role)?.trim() || "Sub-agent";
        const rawStatus = asString(payload.status) ?? "running";
        const status: ChatSubAgentStatus =
          rawStatus === "completed"
            ? "completed"
            : rawStatus === "failed"
              ? "failed"
              : "running";
        const summary = asString(payload.summary)?.trim() || undefined;
        const existing = subAgentsById.get(id);
        if (existing) {
          subAgentsById.set(id, {
            ...existing,
            role,
            status,
            summary: summary ?? existing.summary,
            completed_at:
              status === "running" ? existing.completed_at : ev.created_at,
          });
        } else {
          subAgentOrder.push(id);
          subAgentsById.set(id, {
            id,
            role,
            status,
            summary,
            started_at: ev.created_at,
            completed_at: status === "running" ? undefined : ev.created_at,
          });
        }
        break;
      }
      case "comms_room_opened": {
        const roomId = asString(payload.room_id)?.trim();
        if (!roomId) break;
        const title = asString(payload.title)?.trim() || "Agent Comms Room";
        const topic = asString(payload.topic)?.trim() || undefined;
        const rawParticipants = Array.isArray(payload.participant_agent_ids)
          ? payload.participant_agent_ids.filter(
              (item): item is string => typeof item === "string" && item.length > 0,
            )
          : [];
        if (!commsRoomsById.has(roomId)) {
          commsRoomOrder.push(roomId);
        }
        commsRoomsById.set(roomId, {
          roomId,
          title,
          topic,
          participantAgentIds: rawParticipants,
          seq: ev.seq,
          turnId,
          createdAt: ev.created_at,
        });
        break;
      }
      case "comms_room_closed": {
        const roomId = asTrimmedString(payload.room_id);
        if (!roomId) break;
        commsRoomsClosedById.set(roomId, {
          roomId,
          title: asTrimmedString(payload.title) ?? "Agent Comms Room",
          summary: asTrimmedString(payload.summary),
          closedByAgentName: asTrimmedString(payload.closed_by_agent_name),
          seq: ev.seq,
          createdAt: ev.created_at,
        });
        break;
      }
      case "question_requested": {
        const questionId = asTrimmedString(payload.question_id);
        if (questionId && !questionStatuses.has(questionId)) {
          questionStatuses.set(questionId, "pending");
        }
        break;
      }
      case "question_answered": {
        const questionId = asTrimmedString(payload.question_id);
        if (!questionId) break;
        questionStatuses.set(
          questionId,
          payload.status === "dismissed" ? "dismissed" : "answered",
        );
        break;
      }
      default:
        break;
    }
  }

  // Expire orphaned pending approvals on terminal turns, and compute `awaiting_approval`
  // solely from remaining pending approvals on non-terminal turns (handling multi-approval turns).
  const pendingApprovalTurnIds = new Set<string>();
  for (const key of approvalOrder) {
    const card = approvalsByKey.get(key);
    if (!card || card.status !== "pending") {
      continue;
    }
    const turnStatus = card.turnId ? turnStatuses.get(card.turnId) : undefined;
    if (card.turnId && isTerminalTurnStatus(turnStatus)) {
      approvalsByKey.set(key, {
        ...card,
        status: "rejected",
        resolution: card.resolution ?? "expired",
        reason:
          card.reason ??
          `Turn ended (${turnStatus}) before approval was resolved.`,
      });
    } else if (card.turnId) {
      pendingApprovalTurnIds.add(card.turnId);
    }
  }

  for (const turnId of pendingApprovalTurnIds) {
    const st = turnStatuses.get(turnId);
    if (!st || st === "running" || st === "queued") {
      turnStatuses.set(turnId, "awaiting_approval");
    }
  }

  let activeTurn: DerivedChatRuntimeState["activeTurn"] = null;
  const queuedTurns: AgentChatTurnItem[] = [];
  const seenTurnIds = new Set<string>();

  for (const turn of sortedTurns) {
    seenTurnIds.add(turn.id);
    const derived = turnStatuses.get(turn.id) ?? turn.status;
    if (derived === "running" || derived === "awaiting_approval") {
      activeTurn = { id: turn.id, turnSeq: turn.turn_seq, status: derived };
    } else if (derived === "queued") {
      queuedTurns.push(turn);
    }
  }

  // Handle turns seen via live SSE before `listChatTurns` refreshes.
  if (!activeTurn) {
    for (const [turnId, status] of turnStatuses.entries()) {
      if (
        !seenTurnIds.has(turnId) &&
        (status === "running" || status === "awaiting_approval")
      ) {
        activeTurn = { id: turnId, turnSeq: sortedTurns.length + 1, status };
      }
    }
  }

  if (!activeTurn && queuedTurns.length > 0) {
    const firstQueued = queuedTurns[0]!;
    activeTurn = {
      id: firstQueued.id,
      turnSeq: firstQueued.turn_seq,
      status: "queued",
    };
  }

  return {
    turnStatuses,
    streamingTextByTurn,
    finalTextByTurn,
    errorByTurn,
    toolCalls: toolCallOrder
      .filter((k) => toolCallsByKey.has(k))
      .map((k) => toolCallsByKey.get(k)!),
    approvals: approvalOrder.map((k) => approvalsByKey.get(k)!),
    checkpointsByTurn,
    commsRoomsOpened: commsRoomOrder
      .filter((id) => !commsRoomsClosedById.has(id))
      .map((id) => commsRoomsById.get(id)!),
    commsRoomsClosed: Array.from(commsRoomsClosedById.values()),
    questionStatuses,
    activeTurn,
    queuedTurns,
    latestEventSeq,
    contextUsage,
    subAgents: subAgentOrder.map((id) => subAgentsById.get(id)!),
  };
}

export function formatTurnWorkDuration(
  startedAt?: string | null,
  completedAt?: string | null,
): string | null {
  if (!startedAt || !completedAt) return null;
  const startMs = Date.parse(startedAt);
  const endMs = Date.parse(completedAt);
  if (Number.isNaN(startMs) || Number.isNaN(endMs) || endMs < startMs) {
    return null;
  }
  const totalSeconds = Math.round((endMs - startMs) / 1000);
  if (totalSeconds < 1) return "<1s";
  if (totalSeconds < 60) return `${totalSeconds}s`;
  const mins = Math.floor(totalSeconds / 60);
  const secs = totalSeconds % 60;
  return secs > 0 ? `${mins}m ${secs}s` : `${mins}m`;
}
