import {
  useCallback,
  useEffect,
  useId,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
  type FormEvent,
  type KeyboardEvent,
} from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Link, useNavigate } from "@tanstack/react-router";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import { ActionIcon } from "../components/ActionIcon";
import { ConversationBackBar, usePaneFocus } from "../components/ChatWorkspace";
import {
  ChatComposer,
  type MentionPaletteEntry,
  type SlashPaletteEntry,
} from "../components/ChatComposer";
import { CopyErrorButton } from "../components/CopyErrorButton";
import {
  ErrorBanner,
  MAX_MESSAGE_BYTES,
  messageByteLength,
  messageLengthAria,
  MessageLengthNotice,
  StaleDataBanner,
  trimMessage,
} from "../components/ErrorBanner";
import { InlineQuestionCard } from "../components/InlineQuestionCard";
import { ModalLayer } from "../components/ModalLayer";
import { SafeMarkdown } from "../components/SafeMarkdown";
import {
  isAgentQuestionItem,
  questionElementId,
  upsertAgentQuestion,
  useAgentQuestionActions,
} from "../lib/agentQuestions";
import {
  classifyToolCall,
  isHiddenToolMessageWrapper,
} from "../lib/chatRuntime";
import {
  reportError,
  type FailedToolDetail,
  type ReportedError,
} from "../lib/errorFormatting";
import { roomNeedsAttention } from "../lib/commsRooms";
import { assignSpeakerSlots } from "../lib/commsSpeakers";
import {
  formatActionName,
  formatAgentInitials,
  formatRelativeTime,
} from "../lib/format";
import { formatAgentRoleLabel } from "../lib/formatRole";
import {
  approvalAffectsInbox,
  approvalHasDecisionCard,
  createCommsStreamHub,
  snapshotRoom,
  useGlobalCommsStream,
  type CommsStreamListener,
  type ScheduleRoomsRefresh,
} from "../lib/globalCommsStream";
import {
  MAX_MENTIONS,
  completeMention,
  extractMentionedAgentIds,
  findActiveMentionQuery,
  findMentions,
  mentionNameKey,
  mentionProblem,
  searchMentionParticipants,
  type MentionParticipant,
} from "../lib/mentions";
import { formatModelDisplayLabel } from "../lib/modelOptions";
import {
  patchQueriesData,
  refetchAfterTransientError,
  wasRefused,
} from "../lib/queryRefresher";
import type {
  AgentQuestionItem,
  CommsEventItem,
  CommsMessageItem,
  CommsParticipantItem,
  CommsRoomDetailResponse,
  CommsRoomKind,
  CommsRoomListResponse,
  CommsRoomStatus,
  CommsRoomSummary,
  CommsStreamEvent,
  CommsTurnItem,
} from "../types";

/** Distance from the bottom that still counts as reading the latest message. */
const TRANSCRIPT_PIN_THRESHOLD_PX = 64;

/** How long a notice jump may take to start scrolling, and to go quiet once it has. */
const NOTICE_JUMP_START_MS = 1000;
const NOTICE_JUMP_IDLE_MS = 200;

/** Keys that scroll the transcript, and so end a notice jump. */
const SCROLL_KEYS: ReadonlySet<string> = new Set([
  "ArrowUp",
  "ArrowDown",
  "PageUp",
  "PageDown",
  "Home",
  "End",
  " ",
]);

type NoticeTurnStatus = "failed" | "interrupted" | "cancelled";
type NoticeJumpKind = NoticeTurnStatus | "approval" | "question";
type EndedTurnStatus = NoticeTurnStatus | "completed";

/** How a turn ended, by the event that says so. */
const TURN_END_EVENTS: Record<string, EndedTurnStatus | undefined> = {
  turn_completed: "completed",
  turn_failed: "failed",
  turn_interrupted: "interrupted",
  turn_cancelled: "cancelled",
};

const TURN_NOTICES: Record<
  NoticeTurnStatus,
  { label: string; pillClass: string; fallbackText: string }
> = {
  failed: {
    label: "Failed",
    pillClass: "pill pill-stopped",
    fallbackText: "Agent turn failed before posting a response.",
  },
  interrupted: {
    label: "Interrupted",
    pillClass: "pill pill-blocked",
    fallbackText: "Agent turn was interrupted before it finished.",
  },
  cancelled: {
    label: "Cancelled",
    pillClass: "pill",
    fallbackText: "Agent turn was cancelled.",
  },
};

type RoomActionKind = "send" | "pause" | "resume" | "close";

/** Stays until it is dismissed or the same action is tried again. */
interface RoomActionError extends ReportedError {
  kind: RoomActionKind;
  retry?: () => void;
}

const ROOM_ACTION_ERROR_TITLES: Record<RoomActionKind, string> = {
  send: "Send message failed",
  pause: "Pause room failed",
  resume: "Resume room failed",
  close: "Close room failed",
};

export type CommsRoomBucket = "all" | "needs_input" | "active" | "closed";

export interface AgentCommsSearchParams {
  room?: string;
  status?: CommsRoomBucket;
  /** Inline question to scroll to in the open room. */
  question?: string;
}

/** A mention query the owner closed, by Escape or by completing it. */
interface MentionDismissal {
  start: number;
  query: string;
  /** Completed mentions stay closed while the owner types on after them. */
  completed: boolean;
}

interface LiveCommsToolCall {
  callId: string;
  toolName: string;
  status: "running" | "succeeded" | "failed";
  summary?: string;
}

interface LiveCommsTurnOverlay {
  turnId: string;
  roomId: string;
  targetAgentId: string;
  targetAgentName: string;
  runtimeKind?: string;
  streamingText: string;
  toolCalls: LiveCommsToolCall[];
  startedAt: string;
  /** Set when the turn is over, but the loaded room does not show it yet. */
  endedAs?: EndedTurnStatus;
}

/** Turns the server adds when an owner continues a room that hit its limit. */
const CONTINUE_TURN_INCREMENT = 20;

const COMMS_BUILTIN_SLASH_COMMANDS: readonly SlashPaletteEntry[] = [
  {
    kind: "command",
    name: "pause",
    description: "Pause automated agent turns in this room",
    badge: "Room",
  },
  {
    kind: "command",
    name: "continue",
    description: `Resume room or extend turn budget (+${CONTINUE_TURN_INCREMENT} turns)`,
    badge: "Room",
  },
  {
    kind: "command",
    name: "close",
    description: "Close this room and archive its transcript",
    badge: "Room",
  },
  {
    kind: "command",
    name: "help",
    description: "Show available room slash commands",
    badge: "Command",
  },
  {
    kind: "command",
    name: "skills",
    description: "Browse available skills and slash commands",
    badge: "Command",
  },
];

const COMMS_BUILTIN_SLASH_COMMAND_NAMES: ReadonlySet<string> = new Set(
  COMMS_BUILTIN_SLASH_COMMANDS.map((entry) => entry.name),
);

const COMMS_HELP_HINT_TEXT =
  `Room slash commands: /pause (pause turns), /continue (resume or extend +${CONTINUE_TURN_INCREMENT} turns), /close (close room), /skills (browse skills), /help (show this hint).`;

function isRoomTurnLimitHit(room: CommsRoomSummary): boolean {
  return room.status === "paused" && room.turn_count >= room.turn_limit;
}

function asRecord(value: unknown): Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : {};
}

function asString(value: unknown): string | undefined {
  return typeof value === "string" && value.length > 0 ? value : undefined;
}

function asBool(value: unknown): boolean | undefined {
  return typeof value === "boolean" ? value : undefined;
}

function formatRoomKindLabel(kind: CommsRoomKind): string {
  return kind === "cross_team" ? "Cross-Team" : "Intra-Team";
}

function formatRoomStatusLabel(status: CommsRoomStatus): string {
  switch (status) {
    case "active":
      return "Active";
    case "paused":
      return "Paused";
    case "needs_owner_input":
      return "Needs Owner Input";
    case "closed":
      return "Closed";
  }
}

function roomStatusPillClass(status: CommsRoomStatus): string {
  switch (status) {
    case "active":
      return "pill pill-running";
    case "paused":
    case "needs_owner_input":
      return "pill pill-blocked";
    case "closed":
      return "pill";
  }
}

function formatInviteProvenance(participant: CommsParticipantItem): string {
  if (participant.invited_by_owner) {
    return "Owner";
  }
  if (participant.invited_by_agent_name) {
    return `Invited by ${participant.invited_by_agent_name}`;
  }
  return "Participant";
}

function renderHighlightedText(text: string, query: string) {
  const trimmed = query.trim();
  if (!trimmed) return text;
  const escaped = trimmed.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const regex = new RegExp(`(${escaped})`, "ig");
  const parts = text.split(regex);
  if (parts.length <= 1) return text;
  const lower = trimmed.toLowerCase();
  return parts.map((part, idx) =>
    part.toLowerCase() === lower ? (
      <mark key={idx} className="chat-hub-search-mark">
        {part}
      </mark>
    ) : (
      part
    ),
  );
}

function isCommsMessageObject(value: unknown): value is CommsMessageItem {
  const rec = asRecord(value);
  return (
    typeof rec.id === "string" &&
    typeof rec.room_id === "string" &&
    typeof rec.seq === "number" &&
    typeof rec.content === "string" &&
    typeof rec.sender_kind === "string"
  );
}

function parsePersistedTools(
  toolSummaryJson: unknown,
): { toolName: string; succeeded: boolean; summary?: string }[] {
  const rec = asRecord(toolSummaryJson);
  const rawTools = Array.isArray(rec.tools) ? rec.tools : [];
  const parsed: { toolName: string; succeeded: boolean; summary?: string }[] =
    [];
  for (const entry of rawTools) {
    const item = asRecord(entry);
    const toolName = asString(item.tool_name);
    if (!toolName) continue;
    parsed.push({
      toolName,
      succeeded: asBool(item.succeeded) ?? true,
      summary: asString(item.summary),
    });
  }
  return parsed;
}

interface FailedToolCall {
  callId: string;
  toolName: string;
  summary?: string;
  failedAt: string;
}

/** Tool calls that failed in a turn which went on to complete. */
interface RecoveredToolFailures {
  turn: CommsTurnItem;
  tools: FailedToolCall[];
  failedAt: string;
}

/** Each turn's tool calls whose last reported outcome was a failure, oldest first. */
function collectFailedToolCalls(
  events: readonly CommsEventItem[],
): Map<string, FailedToolCall[]> {
  const callsByTurn = new Map<string, Map<string, FailedToolCall | null>>();
  for (const event of [...events].sort((a, b) => a.seq - b.seq)) {
    if (event.event_type !== "tool_call_completed") continue;
    const turnId = resolveEventTurnId(event);
    if (!turnId) continue;
    const payload = asRecord(event.payload_json);
    const toolName = asString(payload.tool_name) ?? "tool";
    if (isHiddenToolMessageWrapper(toolName)) continue;
    const callId = asString(payload.call_id) ?? `call_${event.seq}`;
    const calls = callsByTurn.get(turnId) ?? new Map();
    calls.set(
      callId,
      payload.succeeded === false
        ? {
            callId,
            toolName,
            summary: asString(payload.summary),
            failedAt: event.created_at,
          }
        : null,
    );
    callsByTurn.set(turnId, calls);
  }
  return new Map(
    [...callsByTurn].flatMap(([turnId, calls]) => {
      const failed = [...calls.values()].filter((call) => call !== null);
      return failed.length > 0 ? [[turnId, failed] as const] : [];
    }),
  );
}

/** The failed calls that the turn's messages do not already list. */
function withoutReportedTools(
  failed: readonly FailedToolCall[],
  reported: readonly { toolName: string; summary?: string }[],
): FailedToolCall[] {
  const unmatched = [...reported];
  return failed.filter((call) => {
    const index = unmatched.findIndex(
      (tool) => tool.toolName === call.toolName && tool.summary === call.summary,
    );
    if (index === -1) return true;
    unmatched.splice(index, 1);
    return false;
  });
}

/** The turn that posted each message, which only the posting event records. */
function mapMessageTurns(events: readonly CommsEventItem[]): Map<string, string> {
  return new Map(
    events.flatMap((event) => {
      if (event.event_type !== "message_posted") return [];
      const turnId = resolveEventTurnId(event);
      const messageId = asString(
        asRecord(asRecord(event.payload_json).message).id,
      );
      return turnId && messageId ? [[messageId, turnId] as const] : [];
    }),
  );
}

function toFailedToolDetails(
  tools: readonly { toolName: string; summary?: string }[],
): FailedToolDetail[] {
  return tools.map((tool) => ({
    toolName: classifyToolCall(tool.toolName).displayName,
    reason: tool.summary,
  }));
}

/** The concrete tool name, as in /chat; hover for exactly what the harness sent. */
function ToolName({ toolName }: { toolName: string }) {
  return (
    <span className="comms-tool-name" title={toolName}>
      {classifyToolCall(toolName).displayName}
    </span>
  );
}

function FailedToolList({ tools }: { tools: readonly FailedToolCall[] }) {
  return (
    <ul className="comms-failed-tools" aria-label="Failed tool calls">
      {tools.map((tool) => (
        <li key={tool.callId}>
          <ToolName toolName={tool.toolName} />
          <span className="tool-failure-reason">
            {tool.summary ?? "No reason was given."}
          </span>
        </li>
      ))}
    </ul>
  );
}

type TranscriptEntry =
  | { kind: "message"; message: CommsMessageItem }
  | { kind: "notice"; turn: CommsTurnItem }
  | { kind: "tool_failures"; failures: RecoveredToolFailures }
  | { kind: "approval"; card: CommsApprovalCardState }
  | { kind: "question"; question: AgentQuestionItem };

function parseTimestamp(value: string | null | undefined): number | null {
  const t = value ? Date.parse(value) : Number.NaN;
  return Number.isNaN(t) ? null : t;
}

/**
 * Messages in `seq` order, with each ended turn's notice, recovered tool failure,
 * approval card, and question placed by time but never ahead of the message that
 * triggered its turn.
 */
function buildTranscriptTimeline(
  messages: CommsMessageItem[],
  noticeTurns: CommsTurnItem[],
  recoveredFailures: RecoveredToolFailures[],
  approvalCards: CommsApprovalCardState[],
  questions: AgentQuestionItem[],
  turnsById: ReadonlyMap<string, CommsTurnItem>,
): TranscriptEntry[] {
  const positioned: {
    entry: TranscriptEntry;
    at: number;
    /** Breaks ties on `at`; other entries take their triggering message's `seq`. */
    seq: number;
    createdAt: number;
    id: string;
  }[] = [];
  const messageById = new Map<string, { at: number; seq: number }>();
  // Clamped to never run backwards, so clock skew cannot reorder messages.
  let runningAt = 0;
  for (const message of [...messages].sort((a, b) => a.seq - b.seq)) {
    runningAt = Math.max(
      runningAt,
      parseTimestamp(message.created_at) ?? runningAt,
    );
    messageById.set(message.id, { at: runningAt, seq: message.seq });
    positioned.push({
      entry: { kind: "message", message },
      at: runningAt,
      seq: message.seq,
      createdAt: runningAt,
      id: message.id,
    });
  }
  for (const turn of noticeTurns) {
    const trigger = messageById.get(turn.triggered_by_message_id);
    const createdAt = parseTimestamp(turn.created_at);
    const rawAt = parseTimestamp(turn.completed_at) ?? createdAt ?? 0;
    positioned.push({
      entry: { kind: "notice", turn },
      at: Math.max(rawAt, trigger?.at ?? 0),
      // Without a loaded trigger, follow every message of the same instant.
      seq: trigger?.seq ?? Number.MAX_SAFE_INTEGER,
      createdAt: createdAt ?? 0,
      id: turn.id,
    });
  }
  const placeTurnCard = (
    entry: TranscriptEntry,
    id: string,
    turnId: string | undefined,
    createdAtIso: string,
  ) => {
    const triggerId = turnId
      ? turnsById.get(turnId)?.triggered_by_message_id
      : undefined;
    const trigger = triggerId ? messageById.get(triggerId) : undefined;
    const createdAt = parseTimestamp(createdAtIso) ?? 0;
    positioned.push({
      entry,
      at: Math.max(createdAt, trigger?.at ?? 0),
      seq: trigger?.seq ?? Number.MAX_SAFE_INTEGER,
      createdAt,
      id,
    });
  };
  for (const failures of recoveredFailures) {
    placeTurnCard(
      { kind: "tool_failures", failures },
      `tools-${failures.turn.id}`,
      failures.turn.id,
      failures.failedAt,
    );
  }
  for (const card of approvalCards) {
    placeTurnCard({ kind: "approval", card }, card.key, card.turnId, card.createdAt);
  }
  for (const question of questions) {
    placeTurnCard(
      { kind: "question", question },
      question.id,
      question.turn_id,
      question.created_at,
    );
  }
  return positioned
    .sort((a, b) => {
      if (a.at !== b.at) return a.at - b.at;
      if (a.seq !== b.seq) return a.seq - b.seq;
      if (a.entry.kind === "message") return b.entry.kind === "message" ? 0 : -1;
      if (b.entry.kind === "message") return 1;
      return a.createdAt - b.createdAt || a.id.localeCompare(b.id);
    })
    .map(({ entry }) => entry);
}

function isTerminalTurnStatus(status: CommsTurnItem["status"]): boolean {
  return (
    status === "completed" ||
    status === "failed" ||
    status === "interrupted" ||
    status === "cancelled"
  );
}

type TurnEventLike = {
  seq?: number;
  event_type: string;
  turn_id?: string;
  payload_json: unknown;
  created_at: string;
};

function resolveEventTurnId(event: TurnEventLike): string | undefined {
  return event.turn_id ?? asString(asRecord(event.payload_json).turn_id);
}

type CommsApprovalStatus =
  | "pending"
  | "approved"
  | "rejected"
  | "cancelled"
  | "timed_out"
  | "blocked";

interface CommsApprovalCardState {
  key: string;
  /** Absent on a blocked notice, which nobody can act on. */
  decisionCardId?: string;
  turnId?: string;
  targetAgentId?: string;
  status: CommsApprovalStatus;
  action?: string;
  summary: string;
  repository?: string;
  backedByInbox: boolean;
  reason?: string;
  createdAt: string;
}

interface CommsApprovalOutcome {
  approved: boolean;
  resolution: string;
  reason?: string;
}

interface CommsApprovalError extends ReportedError {
  /** The server no longer accepts a decision (409/404), so only a refresh is offered. */
  isConflict: boolean;
}

const BLOCKED_APPROVAL_RESOLUTION = "blocked_requires_owner_approval";

const APPROVAL_STATUS_LABELS: Record<CommsApprovalStatus, string> = {
  pending: "Approval Required",
  approved: "Approved",
  rejected: "Rejected",
  cancelled: "Cancelled",
  timed_out: "Timed Out",
  blocked: "Blocked",
};

const APPROVAL_STATUS_PILL_CLASSES: Record<CommsApprovalStatus, string> = {
  pending: "pill pill-blocked",
  approved: "pill pill-done",
  rejected: "pill pill-stopped",
  cancelled: "pill",
  timed_out: "pill",
  blocked: "pill pill-stopped",
};

function approvalOutcomeStatus({
  approved,
  resolution,
}: CommsApprovalOutcome): CommsApprovalStatus {
  if (approved) return "approved";
  switch (resolution) {
    case "cancelled":
    case "superseded":
      return "cancelled";
    case "timed_out":
    case "expired":
      return "timed_out";
    case BLOCKED_APPROVAL_RESOLUTION:
      return "blocked";
    default:
      return "rejected";
  }
}

function isBlockedApprovalNotice(event: TurnEventLike): boolean {
  const payload = asRecord(event.payload_json);
  return (
    event.event_type === "approval_resolved" &&
    !asString(payload.decision_card_id) &&
    payload.approved === false &&
    payload.resolution === BLOCKED_APPROVAL_RESOLUTION
  );
}

/** Whether an event can affect a card. Silent auto-approvals carry no card id. */
function isApprovalCardEvent(event: TurnEventLike): boolean {
  return approvalHasDecisionCard(event) || isBlockedApprovalNotice(event);
}

/**
 * One card per requested approval plus one per blocked action, in request order.
 * Resolutions without a request (such as auto-approvals) are left out.
 */
function deriveApprovalCards(
  persistedEvents: readonly CommsEventItem[],
  liveEvents: readonly CommsStreamEvent[],
  endedTurnIds: ReadonlySet<string>,
  localOutcomes: Readonly<Record<string, CommsApprovalOutcome>>,
): CommsApprovalCardState[] {
  const seenSeqs = new Set<number>();
  const events: TurnEventLike[] = [];
  for (const event of [...persistedEvents, ...liveEvents]) {
    if (!isApprovalCardEvent(event)) continue;
    if (typeof event.seq === "number") {
      if (seenSeqs.has(event.seq)) continue;
      seenSeqs.add(event.seq);
    }
    events.push(event);
  }
  events.sort(
    (a, b) =>
      (a.seq ?? Number.MAX_SAFE_INTEGER) - (b.seq ?? Number.MAX_SAFE_INTEGER),
  );

  const outcomes = new Map<string, CommsApprovalOutcome>();
  for (const event of events) {
    if (event.event_type !== "approval_resolved") continue;
    const payload = asRecord(event.payload_json);
    const cardId = asString(payload.decision_card_id);
    if (!cardId) continue;
    outcomes.set(cardId, {
      approved: payload.approved === true,
      resolution: asString(payload.resolution) ?? "",
      reason: asString(payload.reason),
    });
  }

  const cards = new Map<string, CommsApprovalCardState>();
  events.forEach((event, index) => {
    const payload = asRecord(event.payload_json);
    const base = {
      turnId: resolveEventTurnId(event),
      targetAgentId: asString(payload.target_agent_id),
      createdAt: event.created_at,
    };
    if (isBlockedApprovalNotice(event)) {
      const key = `blocked-${event.seq ?? `live-${index}`}`;
      cards.set(key, {
        ...base,
        key,
        status: "blocked",
        summary:
          asString(payload.reason) ??
          "This action needs your approval, so it was not performed.",
        backedByInbox: false,
      });
      return;
    }
    const cardId = asString(payload.decision_card_id);
    if (event.event_type !== "approval_requested" || !cardId) return;
    if (cards.has(cardId)) return;

    let outcome = outcomes.get(cardId) ?? localOutcomes[cardId];
    // A turn can end (e.g. on a server restart) without ever resolving its request.
    if (!outcome && base.turnId && endedTurnIds.has(base.turnId)) {
      outcome = {
        approved: false,
        resolution: "cancelled",
        reason: "The turn ended before a decision was made.",
      };
    }
    cards.set(cardId, {
      ...base,
      key: cardId,
      decisionCardId: cardId,
      status: outcome ? approvalOutcomeStatus(outcome) : "pending",
      action: asString(payload.action),
      summary: asString(payload.summary) ?? "No details were provided.",
      repository: asString(payload.repository),
      backedByInbox: payload.backed_by_inbox === true,
      reason: outcome?.reason,
    });
  });
  return [...cards.values()];
}

/** Ids of decision cards that already have a persisted resolution. */
function persistedResolvedCardIds(
  persistedEvents: readonly CommsEventItem[],
): Set<string> {
  return new Set(
    persistedEvents.flatMap((event) => {
      if (event.event_type !== "approval_resolved") return [];
      return asString(asRecord(event.payload_json).decision_card_id) ?? [];
    }),
  );
}

/** The live approval events that the persisted room does not reflect yet. */
function unpersistedApprovalEvents(
  liveEvents: readonly CommsStreamEvent[],
  persistedEvents: readonly CommsEventItem[],
): CommsStreamEvent[] {
  const persistedSeqs = new Set(persistedEvents.map((event) => event.seq));
  const maxPersistedResolvedSeqByCard = new Map<string, number>();
  for (const event of persistedEvents) {
    if (event.event_type !== "approval_resolved") continue;
    const cardId = asString(asRecord(event.payload_json).decision_card_id);
    if (!cardId) continue;
    maxPersistedResolvedSeqByCard.set(
      cardId,
      Math.max(maxPersistedResolvedSeqByCard.get(cardId) ?? -1, event.seq),
    );
  }
  const requestedCardIds = new Set(
    persistedEvents.flatMap((event) => {
      if (event.event_type !== "approval_requested") return [];
      return asString(asRecord(event.payload_json).decision_card_id) ?? [];
    }),
  );
  return liveEvents.filter((event) => {
    if (typeof event.seq === "number" && persistedSeqs.has(event.seq)) {
      return false;
    }
    const cardId = asString(asRecord(event.payload_json).decision_card_id);
    if (!cardId) return true;
    const maxResolvedSeq = maxPersistedResolvedSeqByCard.get(cardId);
    if (event.event_type === "approval_requested") {
      // A persisted resolution settles the request too; keeping it could revive the card.
      return maxResolvedSeq === undefined && !requestedCardIds.has(cardId);
    }
    // A newer resolution overrides the persisted one until a refetch catches up.
    return (
      maxResolvedSeq === undefined ||
      (typeof event.seq === "number" && event.seq > maxResolvedSeq)
    );
  });
}

const MAX_BUFFERED_INACTIVE_ROOMS = 20;
const MAX_INACTIVE_ROOM_APPROVAL_EVENTS = 50;
const MAX_TERMINAL_TURNS_PER_ROOM = 50;

/** Replaces one room's buffer, making it the most recent; an empty one is removed. */
function withRoomBuffer<T>(
  buffers: Record<string, T[]>,
  roomId: string,
  buffer: T[],
): Record<string, T[]> {
  const { [roomId]: _previous, ...rest } = buffers;
  return buffer.length > 0 ? { ...rest, [roomId]: buffer } : rest;
}

/**
 * Trims every room but the open one to its newest `maxPerRoom` entries, and drops the
 * least recently updated rooms. Those rooms refetch their persisted state when opened.
 */
function boundInactiveRoomBuffers<T>(
  buffers: Record<string, T[]>,
  activeRoomId: string | null,
  maxPerRoom: number,
): Record<string, T[]> {
  const inactiveIds = Object.keys(buffers).filter((id) => id !== activeRoomId);
  const evictedIds = new Set(inactiveIds.slice(0, -MAX_BUFFERED_INACTIVE_ROOMS));
  if (
    evictedIds.size === 0 &&
    inactiveIds.every((id) => buffers[id]!.length <= maxPerRoom)
  ) {
    return buffers;
  }
  return Object.fromEntries(
    Object.entries(buffers)
      .filter(([id]) => !evictedIds.has(id))
      .map(([id, buffer]) => [
        id,
        id === activeRoomId ? buffer : buffer.slice(-maxPerRoom),
      ]),
  );
}

/** Drops the given keys, returning the same object when none are present. */
function omitKeys<T>(
  record: Record<string, T>,
  keys: ReadonlySet<string>,
): Record<string, T> {
  const entries = Object.entries(record);
  const kept = entries.filter(([key]) => !keys.has(key));
  return kept.length === entries.length ? record : Object.fromEntries(kept);
}

function approvalElementId(card: CommsApprovalCardState): string {
  return `approval-${card.key}`;
}

/** Shares its look and controls with the approval card in personal /chat. */
function CommsApprovalCard({
  card,
  roomId,
  agentName,
  speakerClassName,
  resolving,
  error,
  onApprove,
  onReject,
  onRefresh,
  onDismissError,
}: {
  card: CommsApprovalCardState;
  roomId: string;
  agentName: string;
  speakerClassName: string;
  resolving: boolean;
  error?: CommsApprovalError;
  onApprove: (cardId: string) => void;
  onReject: (cardId: string, note: string) => void;
  onRefresh: (cardId: string) => void;
  onDismissError: (cardId: string) => void;
}) {
  const [rejectNote, setRejectNote] = useState("");
  const { decisionCardId } = card;
  const isPending = card.status === "pending";
  const isConflict = error?.isConflict ?? false;
  const isLocked = resolving || isConflict;
  const actionLabel = card.action ? formatActionName(card.action) : "action";

  return (
    <div
      id={approvalElementId(card)}
      className={`chat-approval-card comms-approval-card is-${card.status}${speakerClassName}`}
      role="region"
      aria-label={
        card.status === "blocked" && !decisionCardId
          ? `Blocked action for ${agentName}`
          : `Approval request from ${agentName}: ${actionLabel}`
      }
    >
      <div className="chat-approval-head">
        <span className="comms-msg-avatar" aria-hidden="true">
          {formatAgentInitials(agentName)}
        </span>
        <strong className="comms-msg-name">{agentName}</strong>
        {card.action ? (
          <span className="comms-role-badge chat-approval-action">
            {actionLabel}
          </span>
        ) : null}
        <span className={APPROVAL_STATUS_PILL_CLASSES[card.status]}>
          {APPROVAL_STATUS_LABELS[card.status]}
        </span>
        {card.repository ? (
          <code className="mono-ref">{card.repository}</code>
        ) : null}
      </div>

      <p className="chat-approval-summary">{card.summary}</p>

      {!isPending &&
      card.reason &&
      card.reason.trim() !== card.summary.trim() ? (
        <p className="chat-approval-reason">Reason: {card.reason}</p>
      ) : null}

      {isPending && error ? (
        <ErrorBanner
          details={{
            title: `Resolving approval for ${actionLabel} failed`,
            message: error.message,
            agentName,
            roomId,
            turnId: card.turnId,
            timestamp: error.at,
          }}
          // Dismissing a conflict would unlock buttons the server no longer accepts.
          onDismiss={isConflict ? undefined : () => onDismissError(card.key)}
        />
      ) : null}

      {isPending && decisionCardId ? (
        <div className="chat-approval-controls">
          <input
            type="text"
            className="field-input inbox-field-control chat-approval-note"
            aria-label={`Approval note for ${actionLabel}`}
            placeholder="Optional note (used if rejecting)"
            value={rejectNote}
            disabled={isLocked}
            onChange={(e) => setRejectNote(e.target.value)}
          />
          <div className="chat-approval-buttons">
            <button
              type="button"
              className="inbox-btn inbox-btn-primary roster-btn-sm"
              disabled={isLocked}
              onClick={() => onApprove(decisionCardId)}
            >
              {resolving && !isConflict ? "Resolving..." : "Approve"}
            </button>
            <button
              type="button"
              className="inbox-btn inbox-btn-warning roster-btn-sm"
              disabled={isLocked}
              onClick={() => onReject(decisionCardId, rejectNote.trim())}
            >
              Reject
            </button>
            {isConflict ? (
              <button
                type="button"
                className="inbox-btn roster-btn-sm"
                disabled={resolving}
                onClick={() => onRefresh(decisionCardId)}
              >
                {resolving ? "Refreshing..." : "Refresh"}
              </button>
            ) : null}
            {card.backedByInbox ? (
              <Link
                className="roster-inline-link"
                to="/inbox"
                search={{ card: decisionCardId }}
              >
                View in Inbox
              </Link>
            ) : null}
          </div>
        </div>
      ) : null}
    </div>
  );
}

function foldTurnOverlay(
  roomId: string,
  turnId: string,
  persistedTurn: CommsTurnItem | undefined,
  persistedEvents: readonly CommsEventItem[],
  liveEvents: readonly CommsStreamEvent[],
): LiveCommsTurnOverlay {
  const seenSeqs = new Set<number>();
  let maxPersistedSeq = 0;

  const sortedPersisted = [...persistedEvents].sort((a, b) => a.seq - b.seq);
  const merged: TurnEventLike[] = [];
  for (const ev of sortedPersisted) {
    if (seenSeqs.has(ev.seq)) continue;
    seenSeqs.add(ev.seq);
    if (ev.seq > maxPersistedSeq) {
      maxPersistedSeq = ev.seq;
    }
    merged.push(ev);
  }

  const sequencedLive: (CommsStreamEvent & { seq: number })[] = [];
  const unsequencedLive: CommsStreamEvent[] = [];
  for (const ev of liveEvents) {
    if (typeof ev.seq === "number") {
      if (ev.seq <= maxPersistedSeq || seenSeqs.has(ev.seq)) {
        continue;
      }
      seenSeqs.add(ev.seq);
      sequencedLive.push(ev as CommsStreamEvent & { seq: number });
    } else {
      unsequencedLive.push(ev);
    }
  }
  sequencedLive.sort((a, b) => a.seq - b.seq);
  merged.push(...sequencedLive, ...unsequencedLive);

  let targetAgentId = persistedTurn?.target_agent_id ?? "";
  let targetAgentName = persistedTurn?.target_agent_name ?? "Agent";
  let runtimeKind: string | undefined;
  let streamingText = "";
  let startedAt =
    persistedTurn?.started_at ??
    persistedTurn?.created_at ??
    merged[0]?.created_at ??
    "";
  let toolCalls: LiveCommsToolCall[] = [];
  let endedAs: EndedTurnStatus | undefined;

  for (const ev of merged) {
    endedAs = TURN_END_EVENTS[ev.event_type] ?? endedAs;
    const payload = asRecord(ev.payload_json);
    const payloadAgentId = asString(payload.target_agent_id);
    if (!targetAgentId && payloadAgentId) {
      targetAgentId = payloadAgentId;
    }
    const payloadAgentName = asString(payload.target_agent_name);
    if (
      payloadAgentName &&
      (!targetAgentName || targetAgentName === "Agent")
    ) {
      targetAgentName = payloadAgentName;
    }
    if (!startedAt && ev.created_at) {
      startedAt = ev.created_at;
    }

    switch (ev.event_type) {
      case "turn_started": {
        runtimeKind = asString(payload.runtime_kind) ?? runtimeKind;
        if (payloadAgentName) {
          targetAgentName = payloadAgentName;
        }
        if (payloadAgentId) {
          targetAgentId = payloadAgentId;
        }
        break;
      }
      case "delta_text": {
        const delta = asString(payload.delta) ?? "";
        if (delta) {
          streamingText += delta;
        }
        break;
      }
      case "tool_call_started": {
        const callId =
          asString(payload.call_id) ??
          `call_${ev.seq ?? toolCalls.length + 1}`;
        const toolName = asString(payload.tool_name) ?? "tool";
        const summary = asString(payload.summary);
        toolCalls = toolCalls.some((c) => c.callId === callId)
          ? toolCalls.map((c) =>
              c.callId === callId
                ? {
                    ...c,
                    toolName,
                    status: c.status === "running" ? "running" : c.status,
                    summary: summary ?? c.summary,
                  }
                : c,
            )
          : [...toolCalls, { callId, toolName, status: "running", summary }];
        break;
      }
      case "tool_call_completed": {
        const callId =
          asString(payload.call_id) ??
          `call_${ev.seq ?? toolCalls.length + 1}`;
        const toolName = asString(payload.tool_name) ?? "tool";
        const succeeded = asBool(payload.succeeded) ?? true;
        const summary = asString(payload.summary);
        const status: "succeeded" | "failed" = succeeded
          ? "succeeded"
          : "failed";
        toolCalls = toolCalls.some((c) => c.callId === callId)
          ? toolCalls.map((c) =>
              c.callId === callId
                ? {
                    ...c,
                    toolName: toolName || c.toolName,
                    status,
                    summary: summary ?? c.summary,
                  }
                : c,
            )
          : [...toolCalls, { callId, toolName, status, summary }];
        break;
      }
      default:
        break;
    }
  }

  return {
    turnId,
    roomId,
    targetAgentId,
    targetAgentName,
    runtimeKind,
    streamingText,
    toolCalls,
    startedAt,
    endedAs,
  };
}

export function AgentCommsView({
  initialSearch = {},
}: {
  initialSearch?: AgentCommsSearchParams;
}) {
  const api = useWorkspaceApi();
  const navigate = useNavigate();
  const queryClient = useQueryClient();

  const closedFooterListId = useId();
  const [closedFooterOpen, setClosedFooterOpen] = useState(false);
  const [closedSearchDismissed, setClosedSearchDismissed] = useState(false);

  const [selectedRoomId, setSelectedRoomId] = useState<string | null>(
    initialSearch.room ?? null,
  );
  // Whether the room was opened on purpose, not just preselected as the first in the list.
  const [roomOpened, setRoomOpened] = useState(Boolean(initialSearch.room));
  const pane = roomOpened ? "conversation" : "list";
  const shellRef = useRef<HTMLDivElement | null>(null);
  usePaneFocus(shellRef, pane);
  const [bucket, setBucket] = useState<CommsRoomBucket>(
    initialSearch.status ?? "all",
  );
  const [searchQuery, setSearchQuery] = useState("");

  // Live SSE overlays (room snapshots & per-turn streaming event logs)
  const [liveRoomSnapshots, setLiveRoomSnapshots] = useState<
    Record<string, CommsRoomSummary>
  >({});
  const [liveTurnEventsByRoom, setLiveTurnEventsByRoom] = useState<
    Record<string, Record<string, CommsStreamEvent[]>>
  >({});

  // Kept apart from turn events, which are dropped once their turn has ended.
  const [liveApprovalEventsByRoom, setLiveApprovalEventsByRoom] = useState<
    Record<string, CommsStreamEvent[]>
  >({});
  // Turns the stream or the persisted room reported as ended. Kept apart from that room, which
  // leaves the cache a while after it was open: text can still trickle in after that.
  const [terminalTurnIdsByRoom, setTerminalTurnIdsByRoom] = useState<
    Record<string, string[]>
  >({});
  // The same, for stream events that arrive before the state is rendered.
  const terminalTurnIdsByRoomRef = useRef(terminalTurnIdsByRoom);
  const updateTerminalTurnIds = useCallback(
    (
      update: (prev: Record<string, string[]>) => Record<string, string[]>,
    ) => {
      const next = update(terminalTurnIdsByRoomRef.current);
      terminalTurnIdsByRoomRef.current = next;
      setTerminalTurnIdsByRoom(next);
    },
    [],
  );
  // Keyed by decision card id
  const [localApprovalOutcomes, setLocalApprovalOutcomes] = useState<
    Record<string, CommsApprovalOutcome>
  >({});
  const [approvalErrors, setApprovalErrors] = useState<
    Record<string, CommsApprovalError>
  >({});
  const resolvingApprovalIdsRef = useRef(new Set<string>());
  const [resolvingApprovalIds, setResolvingApprovalIds] = useState<
    ReadonlySet<string>
  >(new Set());

  // Per-room composer drafts and action errors (strictly keyed by roomId)
  const [draftsByRoom, setDraftsByRoom] = useState<Record<string, string>>({});
  const [actionErrorByRoom, setActionErrorByRoom] = useState<
    Record<string, RoomActionError>
  >({});
  const [commandNoticeByRoom, setCommandNoticeByRoom] = useState<
    Record<string, string | null>
  >({});
  // The room that `/close` asked to close, until the owner confirms it.
  const [closeConfirmRoomId, setCloseConfirmRoomId] = useState<string | null>(
    null,
  );
  // Counts how often `/close` was used, since each time moves the focus to the question.
  const [closeConfirmRequests, setCloseConfirmRequests] = useState(0);
  const closeConfirmId = useId();
  const keepOpenBtnRef = useRef<HTMLButtonElement | null>(null);
  const [slashPaletteManualOpen, setSlashPaletteManualOpen] = useState(false);
  const [slashDismissedDraft, setSlashDismissedDraft] = useState<string | null>(
    null,
  );
  const [slashActiveIndex, setSlashActiveIndex] = useState(0);
  const composerRef = useRef<HTMLTextAreaElement | null>(null);
  const composerWrapRef = useRef<HTMLDivElement | null>(null);
  // Caret in the room composer; null until the owner types or clicks in this room.
  const [composerCaret, setComposerCaret] = useState<number | null>(null);
  const pendingCaretRef = useRef<number | null>(null);
  const [mentionDismissal, setMentionDismissal] =
    useState<MentionDismissal | null>(null);
  const [mentionHighlight, setMentionHighlight] = useState(0);
  const pendingFocusRoomRef = useRef<string | null>(null);
  // Sticky-bottom transcript scroll, as in personal /chat
  const transcriptRef = useRef<HTMLDivElement | null>(null);
  const transcriptContentRef = useRef<HTMLDivElement | null>(null);
  const isPinnedToBottomRef = useRef(true);
  const lastScrollTopRef = useRef(0);
  const lastScrolledRoomRef = useRef<string | null>(null);
  /** `performance.now()` until which scroll events belong to a notice jump, not the reader. */
  const noticeJumpUntilRef = useRef(0);
  /**
   * Element each header pill last jumped to, so repeat clicks step back from it,
   * and the newest one at that time, so a newer one restarts the cycle.
   */
  const lastJumpedNoticeRef = useRef<
    Partial<
      Record<NoticeJumpKind, { elementId: string; newestId: string }>
    >
  >({});
  const prevInitialRoomRef = useRef<string | undefined>(initialSearch.room);
  const prevInitialStatusRef = useRef<CommsRoomBucket | undefined>(
    initialSearch.status,
  );

  // + New Room modal state
  const [newRoomOpen, setNewRoomOpen] = useState(false);
  const [newTitle, setNewTitle] = useState("");
  const [newTopic, setNewTopic] = useState("");
  const [newParticipantIds, setNewParticipantIds] = useState<string[]>([]);
  const [newInitialMessage, setNewInitialMessage] = useState("");
  const [newRoomError, setNewRoomError] = useState<string | null>(null);

  // + Invite Agent modal state
  const [inviteOpen, setInviteOpen] = useState(false);
  const [inviteAgentId, setInviteAgentId] = useState("");
  const [inviteError, setInviteError] = useState<string | null>(null);

  // Sync external URL search changes independently so changing status filter never unpins selectedRoomId
  useEffect(() => {
    if (prevInitialRoomRef.current !== initialSearch.room) {
      prevInitialRoomRef.current = initialSearch.room;
      setSelectedRoomId(initialSearch.room ?? null);
      setRoomOpened(Boolean(initialSearch.room));
    }
  }, [initialSearch.room]);

  useEffect(() => {
    if (prevInitialStatusRef.current !== initialSearch.status) {
      prevInitialStatusRef.current = initialSearch.status;
      setBucket(initialSearch.status ?? "all");
    }
  }, [initialSearch.status]);

  function syncUrlSearch(overrides: Partial<AgentCommsSearchParams>) {
    const nextRoom =
      "room" in overrides
        ? overrides.room
        : roomOpened
          ? (selectedRoomId ?? undefined)
          : undefined;
    const nextStatus =
      "status" in overrides
        ? overrides.status
        : bucket === "all"
          ? undefined
          : bucket;
    void navigate({
      to: "/comms",
      search: {
        room: nextRoom || undefined,
        status: nextStatus && nextStatus !== "all" ? nextStatus : undefined,
      },
      replace: true,
    });
  }

  // Query each status bucket independently so 100 newer closed rooms never hide active/paused/escalated rooms
  const roomsQuery = useQuery<CommsRoomListResponse>({
    queryKey: ["comms-rooms", "all-buckets"],
    queryFn: async ({ signal }) => {
      const [needsInputRes, pausedRes, activeRes, closedRes] =
        await Promise.all([
          api.listCommsRooms({ status: "needs_owner_input" }, signal),
          api.listCommsRooms({ status: "paused" }, signal),
          api.listCommsRooms({ status: "active" }, signal),
          api.listCommsRooms({ status: "closed" }, signal),
        ]);
      const byId = new Map<string, CommsRoomSummary>();
      for (const batch of [
        needsInputRes.rooms,
        pausedRes.rooms,
        activeRes.rooms,
        closedRes.rooms,
      ]) {
        for (const room of batch) {
          const existing = byId.get(room.id);
          if (
            !existing ||
            Date.parse(room.updated_at) > Date.parse(existing.updated_at)
          ) {
            byId.set(room.id, room);
          }
        }
      }
      return {
        org_id:
          needsInputRes.org_id ??
          pausedRes.org_id ??
          activeRes.org_id ??
          closedRes.org_id,
        rooms: Array.from(byId.values()),
      };
    },
    staleTime: 10_000,
    refetchInterval: refetchAfterTransientError,
    retry: false,
  });

  // Retire superseded SSE room snapshots whenever fresh REST room data has >= updated_at
  useEffect(() => {
    const restRooms = roomsQuery.data?.rooms;
    if (!restRooms || restRooms.length === 0) return;
    const restById = new Map(restRooms.map((r) => [r.id, r]));
    setLiveRoomSnapshots((prev) => {
      let changed = false;
      const next: Record<string, CommsRoomSummary> = {};
      for (const [id, snap] of Object.entries(prev)) {
        const rest = restById.get(id);
        if (rest) {
          const restTs = Date.parse(rest.updated_at);
          const snapTs = Date.parse(snap.updated_at);
          if (
            Number.isNaN(snapTs) ||
            (!Number.isNaN(restTs) && restTs >= snapTs)
          ) {
            changed = true;
            continue;
          }
        }
        next[id] = snap;
      }
      return changed ? next : prev;
    });
  }, [roomsQuery.data]);

  function upsertRoomInListCache(updatedRoom: CommsRoomSummary) {
    patchQueriesData<CommsRoomListResponse>(
      queryClient,
      { queryKey: ["comms-rooms", "all-buckets"] },
      (prev) => {
        if (!prev) return prev;
        const exists = prev.rooms.some((r) => r.id === updatedRoom.id);
        return {
          ...prev,
          rooms: exists
            ? prev.rooms.map((r) => (r.id === updatedRoom.id ? updatedRoom : r))
            : [updatedRoom, ...prev.rooms],
        };
      },
    );
  }

  const agentsQuery = useQuery({
    queryKey: ["agents-teams"],
    queryFn: ({ signal }) => api.listAgentsAndTeams(undefined, signal),
    staleTime: 15_000,
    retry: false,
  });

  const orgId = roomsQuery.data?.org_id ?? agentsQuery.data?.org_id;

  const skillsQuery = useQuery({
    queryKey: ["comms-chat-skills", orgId ?? null] as const,
    queryFn: ({ signal }) =>
      typeof api.listChatSkills === "function"
        ? api.listChatSkills({ orgId, signal })
        : Promise.resolve({ commands: [], skills: [] }),
    staleTime: 60_000,
    retry: false,
  });
  const allAgents = useMemo(
    () => agentsQuery.data?.agents ?? [],
    [agentsQuery.data?.agents],
  );
  const activeOrgAgents = useMemo(
    () => allAgents.filter((a) => a.status === "active"),
    [allAgents],
  );
  const agentsById = useMemo(
    () => new Map(allAgents.map((a) => [a.id, a])),
    [allAgents],
  );

  /** Lets a stale `@Name (agent_id)` be recognized once its agent cannot be mentioned. */
  const knownMentionAgents = useMemo<MentionParticipant[]>(
    () => allAgents.map((a) => ({ agent_id: a.id, agent_name: a.name })),
    [allAgents],
  );
  const sharedAgentNames = useMemo(() => {
    const seen = new Set<string>();
    const shared = new Set<string>();
    for (const agent of activeOrgAgents) {
      const key = mentionNameKey(agent.name);
      (seen.has(key) ? shared : seen).add(key);
    }
    return shared;
  }, [activeOrgAgents]);

  // Merge REST room list with strictly newer live SSE room snapshots (prefer fresh REST on timestamp ties)
  const rooms = useMemo(() => {
    const list = roomsQuery.data?.rooms ?? [];
    const byId = new Map<string, CommsRoomSummary>();
    for (const r of list) {
      byId.set(r.id, r);
    }
    for (const [id, snap] of Object.entries(liveRoomSnapshots)) {
      const existing = byId.get(id);
      const snapTs = Date.parse(snap.updated_at);
      const existingTs = existing
        ? Date.parse(existing.updated_at)
        : Number.NEGATIVE_INFINITY;
      if (
        !existing ||
        (!Number.isNaN(snapTs) && !Number.isNaN(existingTs) && snapTs > existingTs)
      ) {
        byId.set(id, snap);
      }
    }
    return Array.from(byId.values()).sort(
      (a, b) => Date.parse(b.updated_at) - Date.parse(a.updated_at),
    );
  }, [liveRoomSnapshots, roomsQuery.data?.rooms]);

  // Search filtering
  const hasActiveSearch = searchQuery.trim().length > 0;
  const filteredRooms = useMemo(() => {
    const q = searchQuery.trim().toLowerCase();
    if (!q) return rooms;
    return rooms.filter((room) => {
      const haystack = [
        room.title,
        room.topic,
        room.latest_message_preview ?? "",
        room.latest_message_sender ?? "",
        ...room.participants.flatMap((p) => [
          p.agent_name,
          p.agent_role,
          formatAgentRoleLabel(p.agent_role),
          p.team_name,
        ]),
      ]
        .join(" ")
        .toLowerCase();
      return haystack.includes(q);
    });
  }, [rooms, searchQuery]);

  const needsInputRooms = useMemo(
    () => filteredRooms.filter(roomNeedsAttention),
    [filteredRooms],
  );
  const activeRooms = useMemo(
    () =>
      filteredRooms.filter(
        (r) => r.status === "active" && !roomNeedsAttention(r),
      ),
    [filteredRooms],
  );
  const closedRooms = useMemo(
    () => filteredRooms.filter((r) => r.status === "closed"),
    [filteredRooms],
  );

  const visibleMainRooms = useMemo(() => {
    switch (bucket) {
      case "needs_input":
        return needsInputRooms;
      case "active":
        return activeRooms;
      case "closed":
        return closedRooms;
      case "all":
        return [...needsInputRooms, ...activeRooms];
    }
  }, [activeRooms, bucket, closedRooms, needsInputRooms]);

  const fallbackRoomId = visibleMainRooms[0]?.id ?? closedRooms[0]?.id ?? null;

  // Pin initial selection once rooms load so SSE reorderings never silently jump selection mid-compose
  useEffect(() => {
    if (selectedRoomId === null && fallbackRoomId !== null) {
      // A link may have selected a room in this same commit; never override it.
      setSelectedRoomId((current) => current ?? fallbackRoomId);
    }
  }, [fallbackRoomId, selectedRoomId]);

  const effectiveRoomId = selectedRoomId ?? fallbackRoomId;
  const selectedRoomIdRef = useRef<string | null>(effectiveRoomId);
  selectedRoomIdRef.current = effectiveRoomId;

  const detailQuery = useQuery({
    queryKey: ["comms-room-detail", effectiveRoomId],
    queryFn: ({ signal }) =>
      api.getCommsRoomDetail(effectiveRoomId!, orgId, signal),
    enabled: Boolean(effectiveRoomId),
    staleTime: 5_000,
    retry: false,
  });

  // Reset room-scoped modal & composer palette state when switching rooms (draftsByRoom stays isolated per room)
  useEffect(() => {
    setInviteOpen(false);
    setInviteError(null);
    setCloseConfirmRoomId(null);
    setSlashPaletteManualOpen(false);
    setSlashDismissedDraft(null);
    setSlashActiveIndex(0);
    setComposerCaret(null);
    setMentionDismissal(null);
    lastJumpedNoticeRef.current = {};
  }, [effectiveRoomId]);

  // Prune any buffered SSE live turn events once detail confirms those turns reached a terminal
  // status, and remember that they did, as the stream may have missed their end. `dataUpdatedAt`
  // covers refetches that only repeat what was already known.
  useEffect(() => {
    const loaded = detailQuery.data;
    if (!loaded) return;
    const roomId = loaded.room.id;
    const terminalTurnIds = new Set(
      loaded.turns.filter((t) => isTerminalTurnStatus(t.status)).map((t) => t.id),
    );
    if (terminalTurnIds.size === 0) return;
    updateTerminalTurnIds((prev) => {
      const existing = prev[roomId] ?? [];
      // Oldest first, as the room lists them. What only the stream reported so far is newer.
      const merged = [...new Set([...terminalTurnIds, ...existing])];
      const kept = merged.slice(-MAX_TERMINAL_TURNS_PER_ROOM);
      if (
        kept.length === existing.length &&
        kept.every((id, index) => id === existing[index])
      ) {
        return prev;
      }
      return boundInactiveRoomBuffers(
        withRoomBuffer(prev, roomId, kept),
        roomId,
        MAX_TERMINAL_TURNS_PER_ROOM,
      );
    });
    setLiveTurnEventsByRoom((prev) => {
      const roomTurns = prev[roomId];
      if (!roomTurns) return prev;
      let changed = false;
      const nextRoomTurns: Record<string, CommsStreamEvent[]> = {};
      for (const [turnId, events] of Object.entries(roomTurns)) {
        if (terminalTurnIds.has(turnId)) {
          changed = true;
          continue;
        }
        nextRoomTurns[turnId] = events;
      }
      if (!changed) return prev;
      return { ...prev, [roomId]: nextRoomTurns };
    });
  }, [detailQuery.data, detailQuery.dataUpdatedAt, updateTerminalTurnIds]);

  // Drop approval state the persisted room now reflects. `dataUpdatedAt` covers refetches
  // that return unchanged data after a live event was buffered.
  useEffect(() => {
    const loaded = detailQuery.data;
    if (!loaded) return;
    const roomId = loaded.room.id;
    setLiveApprovalEventsByRoom((prev) => {
      const buffered = prev[roomId];
      if (!buffered) return prev;
      const remaining = unpersistedApprovalEvents(buffered, loaded.events);
      if (remaining.length === buffered.length) return prev;
      return withRoomBuffer(prev, roomId, remaining);
    });

    const resolvedCardIds = persistedResolvedCardIds(loaded.events);
    setLocalApprovalOutcomes((prev) => omitKeys(prev, resolvedCardIds));

    const endedTurnIds = new Set(
      loaded.turns.filter((t) => isTerminalTurnStatus(t.status)).map((t) => t.id),
    );
    const settledCardIds = new Set(resolvedCardIds);
    for (const event of loaded.events) {
      const turnId = resolveEventTurnId(event);
      const cardId = asString(asRecord(event.payload_json).decision_card_id);
      if (cardId && turnId && endedTurnIds.has(turnId)) {
        settledCardIds.add(cardId);
      }
    }
    setApprovalErrors((prev) => omitKeys(prev, settledCardIds));
  }, [detailQuery.data, detailQuery.dataUpdatedAt]);

  // The room just left loses the open room's exemption from the buffer limits.
  useEffect(() => {
    setLiveApprovalEventsByRoom((prev) =>
      boundInactiveRoomBuffers(
        prev,
        effectiveRoomId,
        MAX_INACTIVE_ROOM_APPROVAL_EVENTS,
      ),
    );
  }, [effectiveRoomId]);

  useEffect(() => {
    if (
      pendingFocusRoomRef.current &&
      pendingFocusRoomRef.current === effectiveRoomId &&
      detailQuery.data?.room.id === effectiveRoomId &&
      detailQuery.data.room.status !== "closed"
    ) {
      pendingFocusRoomRef.current = null;
      composerRef.current?.focus();
    }
  }, [detailQuery.data, effectiveRoomId]);

  const sharedStream = useGlobalCommsStream();
  const subscribeShared = sharedStream?.subscribe;
  const scheduleSharedRoomsRefresh = sharedStream?.scheduleRoomsRefresh;
  // The shell picks the org of the shared stream.
  const ownStreamOrgId = sharedStream ? undefined : orgId;

  // Live `/api/v1/comms/events/stream` updates, over the shell's connection when there is one
  useEffect(() => {
    let sawDisconnect = false;
    let invalidateRoomsTimer: number | null = null;
    let isRefusedRoomsRefreshDue = false;
    const scheduleRoomsRefresh: ScheduleRoomsRefresh = (options) => {
      if (scheduleSharedRoomsRefresh) {
        scheduleSharedRoomsRefresh(options);
        return;
      }
      if (!options?.skipRefused) isRefusedRoomsRefreshDue = true;
      if (invalidateRoomsTimer !== null) return;
      invalidateRoomsTimer = window.setTimeout(() => {
        invalidateRoomsTimer = null;
        const includesRefused = isRefusedRoomsRefreshDue;
        isRefusedRoomsRefreshDue = false;
        void queryClient.invalidateQueries({
          queryKey: ["comms-rooms"],
          predicate: (query) => includesRefused || !wasRefused(query),
        });
      }, 250);
    };

    /** A closed room leaves nothing to confirm, whether or not it can be loaded again. */
    const endCloseConfirm = (roomId: string) =>
      setCloseConfirmRoomId((open) => (open === roomId ? null : open));

    /**
     * Whether the room, as it was last loaded, shows the turn as ended. Nothing would prune
     * what is buffered for such a turn until the room is loaded again.
     */
    const isPersistedAsEnded = (roomId: string, turnId: string): boolean =>
      queryClient
        .getQueryData<CommsRoomDetailResponse>(["comms-room-detail", roomId])
        ?.turns.some(
          (turn) => turn.id === turnId && isTerminalTurnStatus(turn.status),
        ) ?? false;

    const appendLiveTurnEvent = (
      roomId: string,
      turnId: string,
      event: CommsStreamEvent,
    ) => {
      // Most rooms are not loaded, or no longer are. What trails in after a turn of theirs has
      // ended would show it as running again once the room is evicted from the ended turns.
      if (
        isPersistedAsEnded(roomId, turnId) ||
        terminalTurnIdsByRoomRef.current[roomId]?.includes(turnId)
      ) {
        return;
      }
      setLiveTurnEventsByRoom((prev) => {
        const roomTurns = prev[roomId] ?? {};
        const existingEvents = roomTurns[turnId] ?? [];
        if (typeof event.seq === "number") {
          let maxSeq = 0;
          for (const e of existingEvents) {
            if (typeof e.seq === "number") {
              if (e.seq === event.seq) {
                return prev;
              }
              if (e.seq > maxSeq) {
                maxSeq = e.seq;
              }
            }
          }
          if (event.seq <= maxSeq) {
            return prev;
          }
        }
        return {
          ...prev,
          [roomId]: {
            ...roomTurns,
            [turnId]: [...existingEvents, event],
          },
        };
      });
    };

    const appendLiveApprovalEvent = (
      roomId: string,
      event: CommsStreamEvent,
    ) => {
      const activeRoomId = selectedRoomIdRef.current;
      setLiveApprovalEventsByRoom((prev) => {
        const existing = prev[roomId] ?? [];
        if (
          typeof event.seq === "number" &&
          existing.some((e) => e.seq === event.seq)
        ) {
          return prev;
        }
        return boundInactiveRoomBuffers(
          withRoomBuffer(prev, roomId, [...existing, event]),
          activeRoomId,
          MAX_INACTIVE_ROOM_APPROVAL_EVENTS,
        );
      });
    };

    const markTurnTerminal = (roomId: string, turnId: string) => {
      const activeRoomId = selectedRoomIdRef.current;
      updateTerminalTurnIds((prev) => {
        const existing = prev[roomId] ?? [];
        if (existing.includes(turnId)) return prev;
        return boundInactiveRoomBuffers(
          withRoomBuffer(
            prev,
            roomId,
            [...existing, turnId].slice(-MAX_TERMINAL_TURNS_PER_ROOM),
          ),
          activeRoomId,
          MAX_TERMINAL_TURNS_PER_ROOM,
        );
      });
    };

    // The shell already refreshes these for the events on its stream.
    const refreshOwnerQueues = () => {
      if (subscribeShared) return;
      void queryClient.invalidateQueries({ queryKey: ["inbox"] });
      void queryClient.invalidateQueries({ queryKey: ["decision-cards"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
    };

    const clearLiveTurn = (roomId: string, turnId: string) => {
      setLiveTurnEventsByRoom((prev) => {
        const roomTurns = prev[roomId];
        if (!roomTurns || !(turnId in roomTurns)) return prev;
        const nextRoomTurns = { ...roomTurns };
        delete nextRoomTurns[turnId];
        return { ...prev, [roomId]: nextRoomTurns };
      });
    };

    /**
     * What a turn streamed is all there is of it until the room is refetched, which may keep
     * failing. So it stays on screen, marked as ended, until the room shows how the turn ended.
     */
    const endLiveTurn = (
      roomId: string,
      turnId: string,
      event: CommsStreamEvent,
    ) => {
      markTurnTerminal(roomId, turnId);
      if (roomId !== selectedRoomIdRef.current) {
        // Refetched when it is opened, so nothing would prune its turns until then.
        clearLiveTurn(roomId, turnId);
        return;
      }
      setLiveTurnEventsByRoom((prev) => {
        const roomTurns = prev[roomId] ?? {};
        const events = roomTurns[turnId];
        // The reply of a completed turn has already taken the place of what it streamed.
        if (!events && event.event_type === "turn_completed") return prev;
        return {
          ...prev,
          [roomId]: { ...roomTurns, [turnId]: [...(events ?? []), event] },
        };
      });
    };

    const listener: Required<CommsStreamListener> = {
      onStateChange: (state) => {
        if (state === "reconnecting" || state === "error") {
          sawDisconnect = true;
        } else if (state === "open" && sawDisconnect) {
          sawDisconnect = false;
          // Preserve accumulated live overlays while refetching authoritative room detail & events
          scheduleRoomsRefresh({ skipRefused: true });
          void queryClient.invalidateQueries({
            queryKey: ["comms-room-detail"],
          });
        } else if (state === "open") {
          // The server is there, so a list that failed to load need not wait for an event. One
          // that was refused would only be refused again.
          const failedLists = queryClient.getQueryCache().findAll({
            queryKey: ["comms-rooms", "all-buckets"],
            predicate: (query) =>
              query.state.status === "error" && !wasRefused(query),
          });
          if (failedLists.length > 0) {
            scheduleRoomsRefresh({ skipRefused: true });
          }
        }
      },
      onEvent: (event: CommsStreamEvent, isLagRecovery = false) => {
        const payload = asRecord(event.payload_json);
        const roomId = event.room_id;
        const turnId = resolveEventTurnId(event);

        switch (event.event_type) {
          case "room_snapshot": {
            const roomSnap = snapshotRoom(event);
            if (roomSnap) {
              if (roomSnap.status === "closed") endCloseConfirm(roomSnap.id);
              setLiveRoomSnapshots((prev) => ({
                ...prev,
                [roomSnap.id]: roomSnap,
              }));
              const cachedRoom =
                queryClient.getQueryData<CommsRoomDetailResponse>([
                  "comms-room-detail",
                  roomSnap.id,
                ])?.room;
              const snapshotDiffersFromDetail =
                cachedRoom !== undefined &&
                (cachedRoom.updated_at !== roomSnap.updated_at ||
                  cachedRoom.status !== roomSnap.status ||
                  cachedRoom.turn_count !== roomSnap.turn_count ||
                  cachedRoom.active_turn_count !== roomSnap.active_turn_count ||
                  cachedRoom.message_count !== roomSnap.message_count ||
                  (cachedRoom.pending_question_count ?? 0) !==
                    (roomSnap.pending_question_count ?? 0) ||
                  (cachedRoom.pending_approval_count ?? 0) !==
                    (roomSnap.pending_approval_count ?? 0));
              if (isLagRecovery || snapshotDiffersFromDetail) {
                // Rooms that are not open are only marked stale, and refetch when opened.
                void queryClient.invalidateQueries({
                  queryKey: ["comms-room-detail", roomSnap.id],
                  refetchType: "active",
                });
              }
            }
            break;
          }
          case "turn_started": {
            if (!turnId) break;
            appendLiveTurnEvent(roomId, turnId, event);
            scheduleRoomsRefresh();
            void queryClient.invalidateQueries({
              queryKey: ["comms-room-detail", roomId],
            });
            break;
          }
          case "delta_text": {
            if (!turnId) break;
            if (!asString(payload.delta)) break;
            appendLiveTurnEvent(roomId, turnId, event);
            break;
          }
          case "tool_call_started":
          case "tool_call_completed": {
            if (!turnId) break;
            appendLiveTurnEvent(roomId, turnId, event);
            break;
          }
          case "approval_requested":
          case "approval_resolved": {
            if (!isApprovalCardEvent(event)) break;
            appendLiveApprovalEvent(roomId, event);
            void queryClient.invalidateQueries({
              queryKey: ["comms-room-detail", roomId],
            });
            if (approvalHasDecisionCard(event)) scheduleRoomsRefresh();
            if (approvalAffectsInbox(event)) refreshOwnerQueues();
            break;
          }
          case "message_posted": {
            const msg = payload.message;
            if (isCommsMessageObject(msg)) {
              patchQueriesData<CommsRoomDetailResponse>(
                queryClient,
                { queryKey: ["comms-room-detail", roomId] },
                (prev) => {
                  if (!prev) return prev;
                  if (prev.messages.some((m) => m.id === msg.id)) return prev;
                  return {
                    ...prev,
                    messages: [...prev.messages, msg].sort(
                      (a, b) => a.seq - b.seq,
                    ),
                  };
                },
              );
            }
            if (turnId) {
              clearLiveTurn(roomId, turnId);
            }
            scheduleRoomsRefresh();
            void queryClient.invalidateQueries({
              queryKey: ["comms-room-detail", roomId],
            });
            break;
          }
          case "turn_completed":
          case "turn_failed":
          case "turn_interrupted":
          case "turn_cancelled": {
            if (turnId) {
              endLiveTurn(roomId, turnId, event);
            }
            scheduleRoomsRefresh();
            void queryClient.invalidateQueries({
              queryKey: ["comms-room-detail", roomId],
            });
            break;
          }
          case "room_escalated": {
            scheduleRoomsRefresh();
            void queryClient.invalidateQueries({
              queryKey: ["comms-room-detail", roomId],
            });
            refreshOwnerQueues();
            break;
          }
          case "question_requested":
          case "question_answered": {
            const { question } = payload;
            if (isAgentQuestionItem(question)) {
              patchQueriesData<CommsRoomDetailResponse>(
                queryClient,
                { queryKey: ["comms-room-detail", roomId] },
                (prev) =>
                  prev && {
                    ...prev,
                    questions: upsertAgentQuestion(prev.questions, question),
                  },
              );
            }
            scheduleRoomsRefresh();
            void queryClient.invalidateQueries({
              queryKey: ["comms-room-detail", roomId],
            });
            refreshOwnerQueues();
            break;
          }
          case "room_closed": {
            endCloseConfirm(roomId);
            scheduleRoomsRefresh();
            void queryClient.invalidateQueries({
              queryKey: ["comms-room-detail", roomId],
            });
            break;
          }
          case "room_created":
          case "room_paused":
          case "room_continued":
          case "room_resumed":
          case "participant_invited":
          case "turn_queued": {
            scheduleRoomsRefresh();
            void queryClient.invalidateQueries({
              queryKey: ["comms-room-detail", roomId],
            });
            break;
          }
          default:
            break;
        }
      },
    };

    const ownHub = subscribeShared ? null : createCommsStreamHub();
    const unsubscribe = (subscribeShared ?? ownHub!.subscribe)(listener);
    const ownSubscription =
      ownHub &&
      api.openCommsEventsStream({
        orgId: ownStreamOrgId,
        onStateChange: ownHub.publishState,
        onEvent: ownHub.publishEvent,
      });

    return () => {
      if (invalidateRoomsTimer !== null) {
        window.clearTimeout(invalidateRoomsTimer);
        invalidateRoomsTimer = null;
      }
      unsubscribe();
      ownSubscription?.close();
    };
  }, [
    api,
    ownStreamOrgId,
    queryClient,
    scheduleSharedRoomsRefresh,
    subscribeShared,
    updateTerminalTurnIds,
  ]);

  const newRoomParticipants = useMemo<MentionParticipant[]>(
    () =>
      newParticipantIds.flatMap((id) => {
        const agent = agentsById.get(id);
        return agent
          ? [{ agent_id: agent.id, agent_name: agent.name, agent_role: agent.role }]
          : [];
      }),
    [agentsById, newParticipantIds],
  );
  const newMentionProblem = mentionProblem(
    trimMessage(newInitialMessage),
    newRoomParticipants,
    knownMentionAgents,
  );
  const newInitialMessageBytes = useMemo(
    () => messageByteLength(newInitialMessage),
    [newInitialMessage],
  );
  const isNewInitialMessageTooLong = newInitialMessageBytes > MAX_MESSAGE_BYTES;

  // Mutations
  const createRoomMutation = useMutation({
    mutationFn: () =>
      api.createCommsRoom({
        org_id: orgId,
        title: newTitle.trim(),
        topic: newTopic.trim() || undefined,
        participant_agent_ids: newParticipantIds,
        initial_message: trimMessage(newInitialMessage) || undefined,
        mentioned_agent_ids: extractMentionedAgentIds(
          trimMessage(newInitialMessage),
          newRoomParticipants,
          knownMentionAgents,
        ),
      }),
    onSuccess: (created) => {
      setNewRoomOpen(false);
      setNewTitle("");
      setNewTopic("");
      setNewParticipantIds([]);
      setNewInitialMessage("");
      setNewRoomError(null);
      pendingFocusRoomRef.current = created.room.id;
      setSelectedRoomId(created.room.id);
      setRoomOpened(true);
      if (bucket === "closed") {
        setBucket("all");
      }
      // The event of a new room can arrive, and the room be loaded, before this answer does. It
      // says how the room was when it was created, so what is loaded is never older.
      queryClient.setQueryData<CommsRoomDetailResponse>(
        ["comms-room-detail", created.room.id],
        (prev) => (prev ? undefined : created),
      );
      // Starts a list that has not loaded with the new room. One that has is only patched.
      queryClient.setQueryData<CommsRoomListResponse>(
        ["comms-rooms", "all-buckets"],
        (prev) =>
          prev
            ? undefined
            : { org_id: created.room.org_id, rooms: [created.room] },
      );
      const isListed = queryClient
        .getQueryData<CommsRoomListResponse>(["comms-rooms", "all-buckets"])
        ?.rooms.some((room) => room.id === created.room.id);
      if (!isListed) upsertRoomInListCache(created.room);
      syncUrlSearch({ room: created.room.id, status: "all" });
      void queryClient.invalidateQueries({ queryKey: ["comms-rooms"] });
      // An agent may have replied to the opening message before this answer arrived, and its
      // events had no cached room to update.
      void queryClient.invalidateQueries({
        queryKey: ["comms-room-detail", created.room.id],
      });
    },
    onError: (err) => {
      setNewRoomError(
        err instanceof ApiError
          ? err.message
          : "Unable to create communication room.",
      );
    },
  });

  function clearRoomActionError(roomId: string, kind?: RoomActionKind) {
    setActionErrorByRoom((prev) =>
      prev[roomId] && (!kind || prev[roomId].kind === kind)
        ? omitKeys(prev, new Set([roomId]))
        : prev,
    );
  }

  function reportRoomActionError(
    roomId: string,
    kind: RoomActionKind,
    err: unknown,
    fallback: string,
    retry?: () => void,
  ) {
    setActionErrorByRoom((prev) => ({
      ...prev,
      [roomId]: { ...reportError(err, fallback), kind, retry },
    }));
  }

  function retryRoomAction(
    kind: Exclude<RoomActionKind, "send">,
    roomId: string,
  ): void {
    ({
      pause: pauseMutation,
      resume: continueMutation,
      close: closeMutation,
    })[kind].mutate(roomId);
  }

  const postMessageMutation = useMutation({
    onMutate: (vars: {
      roomId: string;
      content: string;
      mentioned_agent_ids: string[];
    }) => clearRoomActionError(vars.roomId, "send"),
    mutationFn: (payload: {
      roomId: string;
      content: string;
      mentioned_agent_ids: string[];
    }) =>
      api.postCommsRoomMessage(
        payload.roomId,
        {
          content: payload.content,
          mentioned_agent_ids: payload.mentioned_agent_ids,
        },
        { orgId },
      ),
    onSuccess: (res, vars) => {
      clearRoomDraft(vars.roomId);
      upsertRoomInListCache(res.room);
      patchQueriesData<CommsRoomDetailResponse>(
        queryClient,
        { queryKey: ["comms-room-detail", vars.roomId] },
        (prev) => {
          if (!prev) return prev;
          const nextMsgs = prev.messages.some((m) => m.id === res.message.id)
            ? prev.messages
            : [...prev.messages, res.message].sort((a, b) => a.seq - b.seq);
          const nextTurns = [...prev.turns];
          for (const t of res.enqueued_turns) {
            if (!nextTurns.some((existing) => existing.id === t.id)) {
              nextTurns.push(t);
            }
          }
          return {
            ...prev,
            room: res.room,
            messages: nextMsgs,
            turns: nextTurns,
          };
        },
      );
      void queryClient.invalidateQueries({ queryKey: ["comms-rooms"] });
      void queryClient.invalidateQueries({
        queryKey: ["comms-room-detail", vars.roomId],
      });
    },
    onError: (err, vars) => {
      // The draft is still in the composer, so Send is the retry.
      reportRoomActionError(vars.roomId, "send", err, "Unable to send message.");
    },
  });

  const pauseMutation = useMutation({
    onMutate: (roomId: string) => clearRoomActionError(roomId, "pause"),
    mutationFn: (roomId: string) => api.pauseCommsRoom(roomId, { orgId }),
    onSuccess: (res) => {
      upsertRoomInListCache(res.room);
      void queryClient.invalidateQueries({ queryKey: ["comms-rooms"] });
      void queryClient.invalidateQueries({
        queryKey: ["comms-room-detail", res.room.id],
      });
    },
    onError: (err, roomId) => {
      reportRoomActionError(
        roomId,
        "pause",
        err,
        "Unable to pause room.",
        () => retryRoomAction("pause", roomId),
      );
    },
  });

  const continueMutation = useMutation({
    onMutate: (roomId: string) => clearRoomActionError(roomId, "resume"),
    mutationFn: (roomId: string) => api.continueCommsRoom(roomId, { orgId }),
    onSuccess: (res) => {
      upsertRoomInListCache(res.room);
      void queryClient.invalidateQueries({ queryKey: ["comms-rooms"] });
      void queryClient.invalidateQueries({
        queryKey: ["comms-room-detail", res.room.id],
      });
    },
    onError: (err, roomId) => {
      reportRoomActionError(
        roomId,
        "resume",
        err,
        "Unable to resume room.",
        () => retryRoomAction("resume", roomId),
      );
    },
  });

  const closeMutation = useMutation({
    onMutate: (roomId: string) => clearRoomActionError(roomId, "close"),
    mutationFn: (roomId: string) => api.closeCommsRoom(roomId, { orgId }),
    onSuccess: (res) => {
      upsertRoomInListCache(res.room);
      void queryClient.invalidateQueries({ queryKey: ["comms-rooms"] });
      void queryClient.invalidateQueries({
        queryKey: ["comms-room-detail", res.room.id],
      });
    },
    onError: (err, roomId) => {
      reportRoomActionError(
        roomId,
        "close",
        err,
        "Unable to close room.",
        () => retryRoomAction("close", roomId),
      );
    },
  });

  const inviteMutation = useMutation({
    mutationFn: (payload: { roomId: string; agentId: string }) =>
      api.inviteCommsRoomParticipant(
        payload.roomId,
        { agent_id: payload.agentId },
        { orgId },
      ),
    onSuccess: (_participant, vars) => {
      setInviteOpen(false);
      setInviteAgentId("");
      setInviteError(null);
      void queryClient.invalidateQueries({ queryKey: ["comms-rooms"] });
      void queryClient.invalidateQueries({
        queryKey: ["comms-room-detail", vars.roomId],
      });
    },
    onError: (err) => {
      setInviteError(
        err instanceof ApiError ? err.message : "Unable to invite agent.",
      );
    },
  });

  function beginApprovalRequest(cardId: string): boolean {
    if (resolvingApprovalIdsRef.current.has(cardId)) return false;
    resolvingApprovalIdsRef.current.add(cardId);
    setResolvingApprovalIds(new Set(resolvingApprovalIdsRef.current));
    return true;
  }

  function endApprovalRequest(cardId: string) {
    resolvingApprovalIdsRef.current.delete(cardId);
    setResolvingApprovalIds(new Set(resolvingApprovalIdsRef.current));
  }

  /** Settles once the room has refetched, whether or not that succeeded. */
  function refreshApprovalState(roomId: string): Promise<void> {
    void queryClient.invalidateQueries({ queryKey: ["inbox"] });
    void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
    return queryClient.invalidateQueries({
      queryKey: ["comms-room-detail", roomId],
    });
  }

  async function handleResolveApproval(
    roomId: string,
    cardId: string,
    approve: boolean,
    note?: string,
  ) {
    if (!beginApprovalRequest(cardId)) return;
    setApprovalErrors(({ [cardId]: _cleared, ...rest }) => rest);

    try {
      const res = await api.resolveCommsRoomApproval(
        roomId,
        cardId,
        note ? { approve, note } : { approve },
        orgId,
      );
      setLocalApprovalOutcomes((prev) => ({
        ...prev,
        [cardId]: {
          approved: res.approved,
          resolution: res.resolution,
          reason: note,
        },
      }));
      void refreshApprovalState(roomId);
    } catch (err) {
      const isConflict =
        err instanceof ApiError && (err.status === 409 || err.status === 404);
      setApprovalErrors((prev) => ({
        ...prev,
        [cardId]: {
          ...reportError(err, "Unable to resolve this approval. Try again."),
          isConflict,
        },
      }));
      // Set before refreshing, so the card stays locked unless the room shows the outcome.
      if (isConflict) await refreshApprovalState(roomId);
    } finally {
      endApprovalRequest(cardId);
    }
  }

  async function handleRefreshApproval(roomId: string, cardId: string) {
    if (!beginApprovalRequest(cardId)) return;
    try {
      await refreshApprovalState(roomId);
    } finally {
      endApprovalRequest(cardId);
    }
  }

  function handleSelectRoom(roomId: string) {
    setSelectedRoomId(roomId);
    setRoomOpened(true);
    syncUrlSearch({ room: roomId });
  }

  function handleBackToRooms() {
    setRoomOpened(false);
    syncUrlSearch({ room: undefined });
  }

  function handleBucketChange(next: CommsRoomBucket) {
    setBucket(next);
    syncUrlSearch({ status: next === "all" ? undefined : next });
  }

  function setRoomDraft(roomId: string, value: string) {
    if (selectedRoomId !== roomId) {
      setSelectedRoomId(roomId);
    }
    setDraftsByRoom((prev) => ({ ...prev, [roomId]: value }));
  }

  function openNewRoomModal() {
    setNewTitle("");
    setNewTopic("");
    setNewParticipantIds([]);
    setNewInitialMessage("");
    setNewRoomError(null);
    setNewRoomOpen(true);
  }

  function toggleNewParticipant(agentId: string) {
    setNewParticipantIds((prev) =>
      prev.includes(agentId)
        ? prev.filter((id) => id !== agentId)
        : [...prev, agentId],
    );
  }

  function handleCreateRoomSubmit(e: FormEvent) {
    e.preventDefault();
    if (createRoomMutation.isPending) return;
    if (!newTitle.trim()) {
      setNewRoomError("Room title is required.");
      return;
    }
    if (newParticipantIds.length === 0) {
      setNewRoomError("Select at least one active participant.");
      return;
    }
    if (newMentionProblem || isNewInitialMessageTooLong) return;
    setNewRoomError(null);
    createRoomMutation.mutate();
  }

  const detail = detailQuery.data ?? null;
  const activeRoom = detail?.room ?? null;
  const participants = detail?.participants ?? [];
  const participantsById = useMemo(
    () => new Map(participants.map((p) => [p.agent_id, p])),
    [participants],
  );

  const activeParticipants = useMemo(
    () => (detail?.participants ?? []).filter((p) => p.status === "active"),
    [detail],
  );
  const knownRoomMentionAgents = useMemo<MentionParticipant[]>(
    () => [...(detail?.participants ?? []), ...knownMentionAgents],
    [detail, knownMentionAgents],
  );

  const invitableAgents = useMemo(() => {
    const existingIds = new Set(participants.map((p) => p.agent_id));
    return activeOrgAgents.filter((a) => !existingIds.has(a.id));
  }, [activeOrgAgents, participants]);

  const endedTurnIds = useMemo(() => {
    const ids = new Set(
      effectiveRoomId ? terminalTurnIdsByRoom[effectiveRoomId] : [],
    );
    if (detail?.room.id === effectiveRoomId) {
      for (const turn of detail?.turns ?? []) {
        if (isTerminalTurnStatus(turn.status)) ids.add(turn.id);
      }
    }
    return ids;
  }, [detail, effectiveRoomId, terminalTurnIdsByRoom]);

  const activeLiveTurns = useMemo(() => {
    if (!effectiveRoomId) return [];
    const detailTurns =
      detail?.room.id === effectiveRoomId ? (detail.turns ?? []) : [];
    const detailEvents =
      detail?.room.id === effectiveRoomId ? (detail.events ?? []) : [];
    const turnsById = new Map(detailTurns.map((t) => [t.id, t]));
    const liveMap = liveTurnEventsByRoom[effectiveRoomId] ?? {};

    const turnIds = new Set<string>();
    for (const turn of detailTurns) {
      if (turn.status === "running" && !endedTurnIds.has(turn.id)) {
        turnIds.add(turn.id);
      }
    }
    for (const turnId of Object.keys(liveMap)) {
      const status = turnsById.get(turnId)?.status;
      if (!status || !isTerminalTurnStatus(status)) turnIds.add(turnId);
    }

    const eventsByTurnId = new Map<string, CommsEventItem[]>();
    for (const ev of detailEvents) {
      const tId = resolveEventTurnId(ev);
      if (!tId || !turnIds.has(tId)) continue;
      const list = eventsByTurnId.get(tId) ?? [];
      list.push(ev);
      eventsByTurnId.set(tId, list);
    }

    const overlays: LiveCommsTurnOverlay[] = [];
    for (const turnId of turnIds) {
      const overlay = foldTurnOverlay(
        effectiveRoomId,
        turnId,
        turnsById.get(turnId),
        eventsByTurnId.get(turnId) ?? [],
        liveMap[turnId] ?? [],
      );
      // All that is worth keeping of a turn that is over is what it said, and not even that
      // once its reply is posted, should anything still trickle in.
      const isKept = overlay.endedAs
        ? overlay.streamingText !== ""
        : !endedTurnIds.has(turnId);
      if (isKept) overlays.push(overlay);
    }
    return overlays;
  }, [detail, effectiveRoomId, endedTurnIds, liveTurnEventsByRoom]);

  const roomTurnsById = useMemo(
    () =>
      new Map(
        (detail?.room.id === effectiveRoomId ? detail.turns : []).map((t) => [
          t.id,
          t,
        ]),
      ),
    [detail, effectiveRoomId],
  );

  const approvalCards = useMemo(
    () =>
      effectiveRoomId
        ? deriveApprovalCards(
            detail?.room.id === effectiveRoomId ? detail.events : [],
            liveApprovalEventsByRoom[effectiveRoomId] ?? [],
            endedTurnIds,
            localApprovalOutcomes,
          )
        : [],
    [
      detail,
      effectiveRoomId,
      endedTurnIds,
      liveApprovalEventsByRoom,
      localApprovalOutcomes,
    ],
  );
  const pendingApprovalCards = approvalCards.filter(
    (card) => card.status === "pending",
  );

  const terminalNoticeTurns = useMemo(
    () =>
      (detail?.room.id === effectiveRoomId ? (detail.turns ?? []) : []).filter(
        (t) => t.status in TURN_NOTICES,
      ),
    [detail, effectiveRoomId],
  );
  const { failedToolsByTurnId, turnIdByMessageId, recoveredFailures } =
    useMemo(() => {
      const loaded = detail?.room.id === effectiveRoomId ? detail : null;
      const failedToolsByTurnId = collectFailedToolCalls(loaded?.events ?? []);
      const turnIdByMessageId = mapMessageTurns(loaded?.events ?? []);
      const recoveredFailures = (loaded?.turns ?? []).flatMap(
        (turn): RecoveredToolFailures[] => {
          if (turn.status !== "completed") return [];
          // A message shows the failed tools it lists, but its list is capped.
          const reported = (loaded?.messages ?? [])
            .filter((message) => turnIdByMessageId.get(message.id) === turn.id)
            .flatMap((message) => parsePersistedTools(message.tool_summary_json))
            .filter((tool) => !tool.succeeded);
          const tools = withoutReportedTools(
            failedToolsByTurnId.get(turn.id) ?? [],
            reported,
          );
          const last = tools[tools.length - 1];
          return last ? [{ turn, tools, failedAt: last.failedAt }] : [];
        },
      );
      return { failedToolsByTurnId, turnIdByMessageId, recoveredFailures };
    }, [detail, effectiveRoomId]);

  const questions = useMemo(
    () => (detail?.room.id === effectiveRoomId ? (detail.questions ?? []) : []),
    [detail, effectiveRoomId],
  );
  // Cards of a turn still running in a live overlay are shown inside it instead.
  const transcriptTimeline = useMemo(() => {
    const liveTurnIds = new Set(
      activeLiveTurns.filter((t) => !t.endedAs).map((t) => t.turnId),
    );
    return buildTranscriptTimeline(
      detail?.messages ?? [],
      terminalNoticeTurns,
      recoveredFailures,
      approvalCards.filter(
        (card) => !card.turnId || !liveTurnIds.has(card.turnId),
      ),
      questions,
      roomTurnsById,
    );
  }, [
    activeLiveTurns,
    approvalCards,
    detail,
    questions,
    recoveredFailures,
    roomTurnsById,
    terminalNoticeTurns,
  ]);

  const pendingQuestionIds = transcriptTimeline.flatMap((entry) =>
    entry.kind === "question" && entry.question.status === "pending"
      ? [questionElementId(entry.question.id)]
      : [],
  );
  const questionActions = useAgentQuestionActions(orgId);
  const linkedQuestionId =
    effectiveRoomId === initialSearch.room ? initialSearch.question : undefined;

  // Taken from the timeline so the header pills step through notices in transcript order.
  const noticeTurnIds = useMemo(() => {
    const ids: Record<NoticeTurnStatus, string[]> = {
      failed: [],
      interrupted: [],
      cancelled: [],
    };
    for (const entry of transcriptTimeline) {
      if (entry.kind !== "notice") continue;
      ids[entry.turn.status as NoticeTurnStatus].push(`turn-${entry.turn.id}`);
    }
    return ids;
  }, [transcriptTimeline]);

  const queuedTurns = useMemo(
    () =>
      (detail?.room.id === effectiveRoomId ? (detail.turns ?? []) : []).filter(
        (t) => t.status === "queued",
      ),
    [detail, effectiveRoomId],
  );

  const loadedRoomId =
    detail && detail.room.id === effectiveRoomId ? detail.room.id : null;

  function scrollTranscriptToBottom() {
    const el = transcriptRef.current;
    if (!el) return;
    noticeJumpUntilRef.current = 0;
    isPinnedToBottomRef.current = true;
    el.scrollTop = el.scrollHeight;
    lastScrollTopRef.current = el.scrollTop;
  }

  function handleTranscriptScroll() {
    const el = transcriptRef.current;
    if (!el) return;
    const now = performance.now();
    if (now < noticeJumpUntilRef.current) {
      noticeJumpUntilRef.current = Math.max(
        noticeJumpUntilRef.current,
        now + NOTICE_JUMP_IDLE_MS,
      );
      lastScrollTopRef.current = el.scrollTop;
      return;
    }
    // A late event from a scroll already accounted for says nothing about the reader.
    if (el.scrollTop === lastScrollTopRef.current) return;
    const distanceFromBottom = el.scrollHeight - el.scrollTop - el.clientHeight;
    if (el.scrollTop < lastScrollTopRef.current && distanceFromBottom > 2) {
      // Only moving up unpins (including small trackpad ticks inside the pin zone):
      // content can also grow before our own scroll event lands.
      isPinnedToBottomRef.current = false;
    } else if (
      distanceFromBottom <= 2 ||
      (el.scrollTop > lastScrollTopRef.current &&
        distanceFromBottom <= TRANSCRIPT_PIN_THRESHOLD_PX)
    ) {
      isPinnedToBottomRef.current = true;
    }
    lastScrollTopRef.current = el.scrollTop;
  }

  /** The reader took over, so scroll events are theirs again. */
  function endNoticeJump() {
    if (performance.now() < noticeJumpUntilRef.current && transcriptRef.current) {
      // The jump recorded its destination; judge the reader from where it actually got.
      lastScrollTopRef.current = transcriptRef.current.scrollTop;
    }
    noticeJumpUntilRef.current = 0;
  }

  function handleTranscriptKeyDown(event: KeyboardEvent<HTMLDivElement>) {
    if (!SCROLL_KEYS.has(event.key)) return;
    const isTyping = (event.target as Element).closest(
      'input, textarea, [contenteditable]:not([contenteditable="false"])',
    );
    if (!isTyping) endNoticeJump();
  }

  /** Jumps to the most recent card of a kind, then one older per click, wrapping around. */
  function jumpToNotice(
    kind: NoticeJumpKind,
    elementIds: string[],
  ) {
    const container = transcriptRef.current;
    const newestId = elementIds[elementIds.length - 1];
    if (!container || !newestId) return;
    const last = lastJumpedNoticeRef.current[kind];
    const lastIndex =
      last?.newestId === newestId ? elementIds.indexOf(last.elementId) : -1;
    const elementId = lastIndex > 0 ? elementIds[lastIndex - 1]! : newestId;
    const el = document.getElementById(elementId);
    if (!el) return;
    lastJumpedNoticeRef.current[kind] = { elementId, newestId };

    // Scroll only the transcript: scrollIntoView would move its ancestors too.
    const elRect = el.getBoundingClientRect();
    // Centered, or at its top when it is taller than the transcript.
    const centered =
      container.scrollTop +
      (elRect.top - container.getBoundingClientRect().top) -
      Math.max(12, (container.clientHeight - elRect.height) / 2);
    const top = Math.min(
      Math.max(0, centered),
      Math.max(0, container.scrollHeight - container.clientHeight),
    );
    // Otherwise new content would pull the reader straight back to the bottom.
    isPinnedToBottomRef.current = false;
    noticeJumpUntilRef.current = performance.now() + NOTICE_JUMP_START_MS;
    lastScrollTopRef.current = top;
    if (typeof container.scrollTo === "function") {
      const reduceMotion = window.matchMedia?.(
        "(prefers-reduced-motion: reduce)",
      ).matches;
      container.scrollTo({ top, behavior: reduceMotion ? "auto" : "smooth" });
    } else {
      container.scrollTop = top;
    }
    if (kind === "question") el.focus({ preventScroll: true });
  }

  // Snap to the bottom when a room's detail first shows, then follow new content while pinned.
  useLayoutEffect(() => {
    const roomChanged = lastScrolledRoomRef.current !== loadedRoomId;
    lastScrolledRoomRef.current = loadedRoomId;
    if (loadedRoomId && (roomChanged || isPinnedToBottomRef.current)) {
      scrollTranscriptToBottom();
    }
  }, [loadedRoomId, detail, activeLiveTurns, approvalCards]);

  // Bring a linked question into view once per link, overriding the snap to the bottom.
  const scrolledQuestionRef = useRef<string | null>(null);
  useEffect(() => {
    if (!linkedQuestionId) {
      scrolledQuestionRef.current = null;
      return;
    }
    const linkKey = `${loadedRoomId ?? ""}:${linkedQuestionId}`;
    if (
      scrolledQuestionRef.current === linkKey ||
      !questions.some((q) => q.id === linkedQuestionId)
    ) {
      return;
    }
    scrolledQuestionRef.current = linkKey;
    jumpToNotice("question", [questionElementId(linkedQuestionId)]);
  }, [linkedQuestionId, loadedRoomId, questions]);

  // Stay pinned when the transcript is resized (composer growth, banners) or content grows late.
  useEffect(() => {
    const container = transcriptRef.current;
    if (!loadedRoomId || !container || typeof ResizeObserver !== "function") {
      return;
    }
    const observer = new ResizeObserver(() => {
      if (isPinnedToBottomRef.current) scrollTranscriptToBottom();
    });
    observer.observe(container);
    if (transcriptContentRef.current) {
      observer.observe(transcriptContentRef.current);
    }
    return () => observer.disconnect();
  }, [loadedRoomId]);

  // Roster first, then anyone who spoke but is no longer (or not yet) in it.
  const speakerSlots = useMemo(
    () =>
      assignSpeakerSlots([
        ...(detail?.participants ?? []).map((p) => p.agent_id),
        ...(detail?.messages ?? []).map((m) => m.sender_agent_id),
        ...(detail?.turns ?? []).map((t) => t.target_agent_id),
        ...activeLiveTurns.map((t) => t.targetAgentId),
      ]),
    [detail, activeLiveTurns],
  );
  function speakerClass(agentId: string | null | undefined): string {
    const slot = agentId ? speakerSlots.get(agentId) : undefined;
    return slot ? ` comms-speaker-${slot}` : "";
  }

  function renderApprovalCard(card: CommsApprovalCardState) {
    const agentName =
      (card.targetAgentId
        ? (participantsById.get(card.targetAgentId)?.agent_name ??
          agentsById.get(card.targetAgentId)?.name)
        : undefined) ??
      (card.turnId
        ? roomTurnsById.get(card.turnId)?.target_agent_name
        : undefined) ??
      "Agent";
    return (
      <CommsApprovalCard
        key={`approval-${card.key}`}
        card={card}
        roomId={effectiveRoomId!}
        agentName={agentName}
        speakerClassName={speakerClass(card.targetAgentId)}
        resolving={resolvingApprovalIds.has(card.key)}
        error={approvalErrors[card.key]}
        onApprove={(cardId) =>
          void handleResolveApproval(effectiveRoomId!, cardId, true)
        }
        onReject={(cardId, note) =>
          void handleResolveApproval(effectiveRoomId!, cardId, false, note)
        }
        onRefresh={(cardId) =>
          void handleRefreshApproval(effectiveRoomId!, cardId)
        }
        onDismissError={(cardId) =>
          setApprovalErrors(({ [cardId]: _dismissed, ...rest }) => rest)
        }
      />
    );
  }

  function renderRecoveredFailures({ turn, tools, failedAt }: RecoveredToolFailures) {
    const agentName =
      participantsById.get(turn.target_agent_id)?.agent_name ??
      turn.target_agent_name;
    const title = `${tools.length} tool ${tools.length === 1 ? "call" : "calls"} failed before ${agentName} finished`;
    return (
      <div
        key={`tools-${turn.id}`}
        className={`comms-recovered-failures${speakerClass(turn.target_agent_id)}`}
        role="group"
        aria-label={title}
      >
        <details>
          <summary>
            <span>{title}</span>
            {tools.map((tool) => (
              <ToolName key={tool.callId} toolName={tool.toolName} />
            ))}
          </summary>
          <FailedToolList tools={tools} />
        </details>
        <CopyErrorButton
          details={{
            title: "Tool call failed",
            message: "The turn went on to complete.",
            failedTools: toFailedToolDetails(tools),
            agentName,
            roomId: turn.room_id,
            turnId: turn.id,
            timestamp: failedAt,
          }}
        />
      </div>
    );
  }

  const activeDraft = activeRoom ? (draftsByRoom[activeRoom.id] ?? "") : "";
  const draftBytes = useMemo(() => messageByteLength(activeDraft), [activeDraft]);
  const activeActionError = activeRoom
    ? (actionErrorByRoom[activeRoom.id] ?? null)
    : null;
  const activeCommandNotice = activeRoom
    ? (commandNoticeByRoom[activeRoom.id] ?? null)
    : null;
  const isSendingInActiveRoom = Boolean(
    activeRoom &&
      postMessageMutation.isPending &&
      postMessageMutation.variables?.roomId === activeRoom.id,
  );

  const isTurnLimitPaused = Boolean(activeRoom && isRoomTurnLimitHit(activeRoom));

  const isBusyAction =
    pauseMutation.isPending ||
    continueMutation.isPending ||
    closeMutation.isPending;

  const composerDisabled = Boolean(
    !activeRoom ||
      activeRoom.status === "closed" ||
      isSendingInActiveRoom,
  );

  // Auto-grow room composer textarea smoothly between 68px and 220px (matching personal /chat).
  useEffect(() => {
    const el = composerRef.current;
    if (!el) return;
    el.style.height = "auto";
    if (el.scrollHeight > 0) {
      el.style.height = `${Math.min(Math.max(el.scrollHeight, 68), 220)}px`;
    }
  }, [activeRoom?.id, activeDraft]);

  // React puts the caret at the end when it sets the value; restore the intended spot.
  useLayoutEffect(() => {
    const caret = pendingCaretRef.current;
    if (caret === null) return;
    pendingCaretRef.current = null;
    composerRef.current?.setSelectionRange(caret, caret);
  });

  const caretIndex = Math.min(
    composerCaret ?? activeDraft.length,
    activeDraft.length,
  );

  // Slash command & skills palette computation (strictly omits /compact and context management).
  const slashTriggerMatch = useMemo(() => {
    if (composerDisabled) return null;
    const afterCaret = activeDraft.slice(caretIndex);
    if (/^[a-zA-Z0-9_.:-]*\//.test(afterCaret)) return null;
    // Inside a word, as in `/cl|ient`, the slash belongs to a path rather than a query,
    // unless the Commands button asks for a replacement.
    if (!slashPaletteManualOpen && /^[a-zA-Z0-9_.:-]/.test(afterCaret)) {
      return null;
    }
    return /(?:^|\s)\/([a-zA-Z0-9_.:-]*)$/.exec(
      activeDraft.slice(0, caretIndex),
    );
  }, [activeDraft, caretIndex, composerDisabled, slashPaletteManualOpen]);

  const slashQuery = slashTriggerMatch ? (slashTriggerMatch[1] ?? "") : "";
  // Room commands act at once and clear the draft, so any other text rules them out.
  const roomCommandsAvailable = /^\s*(?:\/[a-zA-Z0-9_.:-]*\s*)?$/.test(
    activeDraft,
  );

  const slashCatalogEntries = useMemo<SlashPaletteEntry[]>(() => {
    const entries: SlashPaletteEntry[] = [...COMMS_BUILTIN_SLASH_COMMANDS];
    const seenNames = new Set(entries.map((entry) => entry.name.toLowerCase()));
    const catalog = skillsQuery.data;
    if (catalog) {
      for (const cmd of catalog.commands) {
        const lower = cmd.name.toLowerCase();
        if (lower === "compact" || seenNames.has(lower)) continue;
        seenNames.add(lower);
        entries.push({
          kind: "command",
          name: cmd.name,
          description: cmd.description,
          badge: "Command",
        });
      }
      for (const skill of catalog.skills) {
        const lower = skill.name.toLowerCase();
        if (lower === "compact" || seenNames.has(lower)) continue;
        seenNames.add(lower);
        entries.push({
          kind: "skill",
          name: skill.name,
          description: skill.description,
          badge: skill.source,
        });
      }
    }
    return entries;
  }, [skillsQuery.data]);

  const filteredSlashEntries = useMemo(() => {
    const q = slashQuery.trim().toLowerCase();
    const available = roomCommandsAvailable
      ? slashCatalogEntries
      : slashCatalogEntries.filter(
          (entry) => !COMMS_BUILTIN_SLASH_COMMAND_NAMES.has(entry.name),
        );
    if (!q) return available;
    return available.filter(
      (entry) =>
        entry.name.toLowerCase().includes(q) ||
        entry.description.toLowerCase().includes(q),
    );
  }, [roomCommandsAvailable, slashCatalogEntries, slashQuery]);

  // Within prose an unmatched slash is just text, not a failed search.
  const slashPaletteOpen =
    !composerDisabled &&
    (slashPaletteManualOpen ||
      (slashTriggerMatch !== null &&
        slashDismissedDraft !== activeDraft &&
        (roomCommandsAvailable || filteredSlashEntries.length > 0)));

  useEffect(() => {
    setSlashActiveIndex(0);
  }, [slashQuery, slashPaletteOpen]);

  // Inline @mention autocomplete. The slash palette wins when both could open.
  const mentionQuery = useMemo(
    () =>
      composerDisabled || composerCaret === null
        ? null
        : findActiveMentionQuery(activeDraft, caretIndex),
    [activeDraft, caretIndex, composerCaret, composerDisabled],
  );
  const mentionResults = useMemo(
    () =>
      mentionQuery
        ? searchMentionParticipants(mentionQuery.query, activeParticipants)
        : [],
    [activeParticipants, mentionQuery],
  );
  const mentionDismissed =
    mentionQuery !== null &&
    mentionDismissal !== null &&
    mentionDismissal.start === mentionQuery.start &&
    (mentionDismissal.completed
      ? mentionQuery.query.startsWith(mentionDismissal.query)
      : mentionQuery.query === mentionDismissal.query);
  const roomMentions = findMentions(
    activeDraft,
    activeParticipants,
    knownRoomMentionAgents,
  );
  // As in `@Lead,` or `@Lead's`: the text after the mention is not a search.
  const hasFinishedMention = roomMentions.some(
    (m) => m.start === mentionQuery?.start && m.end < caretIndex,
  );
  // A query with spaces that matches nobody is just prose, not a failed search.
  const mentionPaletteOpen =
    mentionQuery !== null &&
    !slashPaletteOpen &&
    !mentionDismissed &&
    activeParticipants.length > 0 &&
    (mentionResults.length > 0 ||
      (!/\s/.test(mentionQuery.query) && !hasFinishedMention));

  // The mention under the caret is being replaced, so it does not use up the cap.
  const otherMentionedIds = new Set(
    roomMentions
      .filter((m) => m.start !== mentionQuery?.start)
      .flatMap((m) => (m.agentIds.length === 1 ? m.agentIds : [])),
  );
  const mentionCapReached = otherMentionedIds.size >= MAX_MENTIONS;
  function completeActiveMention(participant: MentionParticipant) {
    return completeMention(
      activeDraft,
      mentionQuery ?? { start: caretIndex, query: "" },
      participant,
      activeParticipants,
      knownRoomMentionAgents,
    );
  }
  const mentionEntries = mentionResults.map<MentionPaletteEntry>((p) => ({
    agentId: p.agent_id,
    label: completeActiveMention(p).label,
    badge: formatAgentRoleLabel(p.agent_role),
    description: `${p.team_name}${p.is_team_lead ? " lead" : ""}${
      otherMentionedIds.has(p.agent_id) ? " · already mentioned" : ""
    }`,
    disabled: mentionCapReached && !otherMentionedIds.has(p.agent_id),
  }));
  const selectableMentionIndexes = mentionEntries.flatMap((entry, idx) =>
    entry.disabled ? [] : [idx],
  );
  const mentionActiveIndex = selectableMentionIndexes.includes(mentionHighlight)
    ? mentionHighlight
    : (selectableMentionIndexes[0] ?? -1);

  useEffect(() => {
    setMentionHighlight(0);
  }, [mentionQuery?.start, mentionQuery?.query, mentionPaletteOpen]);

  function dismissMentionQuery() {
    if (mentionQuery && !mentionDismissed) {
      setMentionDismissal({ ...mentionQuery, completed: false });
    }
  }

  function applyMentionEntry(entry: MentionPaletteEntry) {
    if (!activeRoom || !mentionQuery || entry.disabled) return;
    const participant = activeParticipants.find(
      (p) => p.agent_id === entry.agentId,
    );
    if (!participant) return;
    const { label, draft, caret } = completeActiveMention(participant);
    setRoomDraft(activeRoom.id, draft);
    setMentionDismissal({
      start: mentionQuery.start,
      query: `${label} `,
      completed: true,
    });
    placeComposerCaret(caret);
  }

  /** Moves the caret once the pending draft change has rendered. */
  function placeComposerCaret(caret: number) {
    pendingCaretRef.current = caret;
    setComposerCaret(caret);
    composerRef.current?.focus();
  }

  useEffect(() => {
    if (!mentionPaletteOpen || !mentionQuery) return;
    function onPointerDown(event: PointerEvent) {
      if (
        mentionQuery &&
        !composerWrapRef.current?.contains(event.target as Node)
      ) {
        setMentionDismissal({ ...mentionQuery, completed: false });
      }
    }
    document.addEventListener("pointerdown", onPointerDown);
    return () => document.removeEventListener("pointerdown", onPointerDown);
  }, [mentionPaletteOpen, mentionQuery]);

  useEffect(() => {
    if (!slashPaletteOpen) return;
    function onPointerDown(event: PointerEvent) {
      if (
        composerWrapRef.current &&
        !composerWrapRef.current.contains(event.target as Node)
      ) {
        setSlashPaletteManualOpen(false);
        setSlashDismissedDraft(activeDraft);
      }
    }
    document.addEventListener("pointerdown", onPointerDown);
    return () => document.removeEventListener("pointerdown", onPointerDown);
  }, [activeDraft, slashPaletteOpen]);

  function clearRoomDraft(roomId: string) {
    setDraftsByRoom((prev) => {
      if (!(roomId in prev)) return prev;
      const next = { ...prev };
      delete next[roomId];
      return next;
    });
    // Caret and closed @query describe the open room's draft, which may be another one.
    if (roomId === selectedRoomIdRef.current) {
      setComposerCaret(null);
      setMentionDismissal(null);
    }
  }

  function clearCommandNotice(roomId: string) {
    setCommandNoticeByRoom((prev) => {
      if (!prev[roomId]) return prev;
      const next = { ...prev };
      delete next[roomId];
      return next;
    });
  }

  function executeRoomSlashCommand(
    commandName: string,
    room: CommsRoomSummary,
  ): boolean {
    const normalized = commandName.toLowerCase();
    setCloseConfirmRoomId(null);
    switch (normalized) {
      case "pause": {
        clearRoomDraft(room.id);
        setSlashPaletteManualOpen(false);
        setSlashDismissedDraft(null);
        if (room.status === "active") {
          clearCommandNotice(room.id);
          if (!isBusyAction) {
            pauseMutation.mutate(room.id);
          }
        } else {
          setCommandNoticeByRoom((prev) => ({
            ...prev,
            [room.id]:
              room.status === "paused"
                ? "Room is already paused."
                : "Only active rooms can be paused.",
          }));
        }
        return true;
      }
      case "continue": {
        clearRoomDraft(room.id);
        setSlashPaletteManualOpen(false);
        setSlashDismissedDraft(null);
        if (room.status === "paused" || room.status === "needs_owner_input") {
          clearCommandNotice(room.id);
          if (!isBusyAction) {
            continueMutation.mutate(room.id);
          }
        } else {
          setCommandNoticeByRoom((prev) => ({
            ...prev,
            [room.id]: "Room is already active.",
          }));
        }
        return true;
      }
      case "close": {
        clearRoomDraft(room.id);
        setSlashPaletteManualOpen(false);
        setSlashDismissedDraft(null);
        clearCommandNotice(room.id);
        // Closing cannot be undone, so a command typed or picked by mistake must not do it.
        if (room.status !== "closed") {
          setCloseConfirmRoomId(room.id);
          setCloseConfirmRequests((count) => count + 1);
        }
        return true;
      }
      case "help": {
        clearRoomDraft(room.id);
        setSlashPaletteManualOpen(false);
        setSlashDismissedDraft(null);
        setCommandNoticeByRoom((prev) => ({
          ...prev,
          [room.id]: COMMS_HELP_HINT_TEXT,
        }));
        return true;
      }
      case "skills": {
        clearRoomDraft(room.id);
        setSlashDismissedDraft(null);
        setSlashPaletteManualOpen(true);
        composerRef.current?.focus();
        return true;
      }
      default:
        return false;
    }
  }

  function dismissCloseConfirm() {
    setCloseConfirmRoomId(null);
    composerRef.current?.focus();
  }

  // So that a second Enter keeps the room open, also when it was asked to close once more.
  useEffect(() => {
    if (closeConfirmRequests > 0) keepOpenBtnRef.current?.focus();
  }, [closeConfirmRequests]);

  const isConfirmingClose =
    activeRoom !== null &&
    activeRoom.status !== "closed" &&
    closeConfirmRoomId === activeRoom.id;
  // Escape also keeps the room open from the composer or anywhere else on the page, unless
  // there is something above the question for it to close first.
  const canEscapeCloseConfirm =
    isConfirmingClose &&
    !newRoomOpen &&
    !inviteOpen &&
    !mentionPaletteOpen &&
    !slashPaletteOpen;
  useEffect(() => {
    if (!canEscapeCloseConfirm) return;
    function onKeyDown(event: globalThis.KeyboardEvent) {
      if (
        event.key !== "Escape" ||
        event.defaultPrevented ||
        event.isComposing ||
        // The shell has dialogs of its own.
        document.querySelector('[role="dialog"][aria-modal="true"]')
      ) {
        return;
      }
      event.preventDefault();
      setCloseConfirmRoomId(null);
    }
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [canEscapeCloseConfirm]);

  function applySlashEntry(entry: SlashPaletteEntry) {
    if (!activeRoom || activeRoom.status === "closed") return;
    if (
      entry.kind === "command" &&
      roomCommandsAvailable &&
      executeRoomSlashCommand(entry.name, activeRoom)
    ) {
      if (entry.name.toLowerCase() !== "close") {
        composerRef.current?.focus();
      }
      return;
    }
    const inserted = `/${entry.name} `;
    // Replace the whole /token at the caret, or append when there is none.
    const head = slashTriggerMatch
      ? activeDraft.slice(0, caretIndex - slashQuery.length - 1)
      : activeDraft.replace(/(\S)$/, "$1 ");
    const tail = slashTriggerMatch
      ? activeDraft.slice(caretIndex).replace(/^[a-zA-Z0-9_.:-]* ?/, "")
      : "";
    setRoomDraft(activeRoom.id, head + inserted + tail);
    setSlashPaletteManualOpen(false);
    setSlashDismissedDraft(null);
    placeComposerCaret(head.length + inserted.length);
  }

  function handleSendMessage(e?: FormEvent) {
    e?.preventDefault();
    if (
      !detail ||
      detail.room.id !== effectiveRoomId ||
      detail.room.status === "closed"
    ) {
      return;
    }
    const targetRoom = detail.room;
    const targetRoomId = targetRoom.id;
    const isSendingForRoom =
      postMessageMutation.isPending &&
      postMessageMutation.variables?.roomId === targetRoomId;
    const content = trimMessage(draftsByRoom[targetRoomId] ?? "");
    if (!content) return;

    const commandMatch = /^\/(pause|continue|close|help|skills)$/i.exec(
      content,
    );
    if (commandMatch?.[1]) {
      executeRoomSlashCommand(commandMatch[1], targetRoom);
      return;
    }

    if (
      targetRoom.status === "paused" ||
      isSendingForRoom ||
      messageByteLength(content) > MAX_MESSAGE_BYTES ||
      mentionProblem(content, activeParticipants, knownRoomMentionAgents)
    ) {
      return;
    }
    setSlashPaletteManualOpen(false);
    setSlashDismissedDraft(null);
    setCloseConfirmRoomId(null);
    dismissMentionQuery();
    clearCommandNotice(targetRoomId);
    scrollTranscriptToBottom();
    postMessageMutation.mutate({
      roomId: targetRoomId,
      content,
      mentioned_agent_ids: extractMentionedAgentIds(
        content,
        activeParticipants,
        knownRoomMentionAgents,
      ),
    });
  }

  function handleComposerKeyDown(e: KeyboardEvent<HTMLTextAreaElement>) {
    if (mentionPaletteOpen && !e.nativeEvent.isComposing) {
      if (e.key === "Escape") {
        e.preventDefault();
        dismissMentionQuery();
        return;
      }
      if (mentionEntries.length > 0) {
        if (e.key === "ArrowDown" || e.key === "ArrowUp") {
          e.preventDefault();
          const count = selectableMentionIndexes.length;
          if (count > 0) {
            const step = e.key === "ArrowDown" ? 1 : count - 1;
            const position =
              selectableMentionIndexes.indexOf(mentionActiveIndex);
            setMentionHighlight(
              selectableMentionIndexes[(position + step) % count] ?? 0,
            );
          }
          return;
        }
        if ((e.key === "Tab" || e.key === "Enter") && !e.shiftKey) {
          // At the cap with nothing selectable, stay put rather than send a half-typed name.
          e.preventDefault();
          const chosen = mentionEntries[mentionActiveIndex];
          if (chosen) {
            applyMentionEntry(chosen);
          }
          return;
        }
      }
    }
    if (slashPaletteOpen && filteredSlashEntries.length > 0) {
      if (e.key === "ArrowDown") {
        e.preventDefault();
        setSlashActiveIndex((idx) => (idx + 1) % filteredSlashEntries.length);
        return;
      }
      if (e.key === "ArrowUp") {
        e.preventDefault();
        setSlashActiveIndex(
          (idx) =>
            (idx - 1 + filteredSlashEntries.length) %
            filteredSlashEntries.length,
        );
        return;
      }
      if (
        e.key === "Tab" ||
        (e.key === "Enter" && !e.shiftKey && !e.nativeEvent.isComposing)
      ) {
        e.preventDefault();
        const chosen =
          filteredSlashEntries[slashActiveIndex] ?? filteredSlashEntries[0];
        if (chosen) {
          applySlashEntry(chosen);
        }
        return;
      }
    }
    if (e.key === "Escape" && slashPaletteOpen) {
      e.preventDefault();
      setSlashPaletteManualOpen(false);
      setSlashDismissedDraft(activeDraft);
      return;
    }
    if (e.key === "Enter" && !e.shiftKey && !e.nativeEvent.isComposing) {
      e.preventDefault();
      handleSendMessage();
    }
  }

  function renderRoomRow(room: CommsRoomSummary) {
    const isSelected = effectiveRoomId === room.id;
    const isNeedsAttention = roomNeedsAttention(room);
    const hasPendingQuestion =
      room.status !== "closed" && (room.pending_question_count ?? 0) > 0;
    const hasPendingApproval =
      room.status !== "closed" && (room.pending_approval_count ?? 0) > 0;
    const isClosed = room.status === "closed";
    // A turn that has ended can still have text trickle in, with no end among those events.
    const endedIds = isSelected
      ? endedTurnIds
      : new Set(terminalTurnIdsByRoom[room.id]);
    const hasLiveTurn =
      room.active_turn_count > 0 ||
      Object.entries(liveTurnEventsByRoom[room.id] ?? {}).some(
        ([turnId, events]) =>
          !endedIds.has(turnId) &&
          !events.some((e) => e.event_type in TURN_END_EVENTS),
      );
    const participantLabel =
      room.participants.length > 0
        ? room.participants.map((p) => p.agent_name).join(", ")
        : "No participants";

    return (
      <div
        key={room.id}
        className={`chat-hub-row${isSelected ? " is-active" : ""}${
          isNeedsAttention ? " is-attention" : ""
        }${isClosed ? " is-archived" : ""}${
          hasActiveSearch ? " is-search-match" : ""
        }`}
      >
        <div className="chat-hub-row-main">
          <button
            type="button"
            className="chat-hub-row-select"
            aria-current={isSelected ? "true" : undefined}
            onClick={() => handleSelectRoom(room.id)}
          >
            <div className="chat-hub-row-line1">
              {hasLiveTurn && !isClosed ? (
                <span
                  className="chat-hub-row-spinner"
                  aria-label="Agent turn running"
                  title="Agent turn running"
                >
                  <svg
                    width="13"
                    height="13"
                    viewBox="0 0 16 16"
                    fill="none"
                    aria-hidden="true"
                  >
                    <circle
                      cx="8"
                      cy="8"
                      r="5.5"
                      stroke="currentColor"
                      strokeOpacity="0.25"
                      strokeWidth="2"
                    />
                    <path
                      d="M13.5 8a5.5 5.5 0 0 0-5.5-5.5"
                      stroke="currentColor"
                      strokeWidth="2"
                      strokeLinecap="round"
                    />
                  </svg>
                </span>
              ) : null}
              <span className="chat-hub-row-title">
                {renderHighlightedText(room.title, searchQuery)}
              </span>
              <span className="chat-hub-row-time">
                {room.turn_count} / {room.turn_limit}
              </span>
            </div>
            <div className="chat-hub-row-line2">
              <span className="chat-hub-row-agent">
                {renderHighlightedText(participantLabel, searchQuery)}
              </span>
              {/* One pill at most: an approval holds up a running turn, so it comes first. */}
              {hasPendingApproval ? (
                <span
                  className="chat-hub-row-status is-attention"
                  title={
                    hasPendingQuestion
                      ? "An approval and a question are waiting for you"
                      : undefined
                  }
                >
                  <span
                    className="chat-hub-row-status-dot"
                    aria-hidden="true"
                  />
                  Needs approval
                </span>
              ) : room.status === "needs_owner_input" || hasPendingQuestion ? (
                <span className="chat-hub-row-status is-attention">
                  <span
                    className="chat-hub-row-status-dot"
                    aria-hidden="true"
                  />
                  Needs input
                </span>
              ) : isRoomTurnLimitHit(room) ? (
                <span className="chat-hub-row-status is-limit-hit">
                  <span
                    className="chat-hub-row-status-dot"
                    aria-hidden="true"
                  />
                  Limit Hit
                </span>
              ) : room.status === "paused" ? (
                <span className="chat-hub-row-status is-attention">
                  <span
                    className="chat-hub-row-status-dot"
                    aria-hidden="true"
                  />
                  Paused
                </span>
              ) : room.status === "closed" ? (
                <span className="chat-hub-row-status is-muted">Closed</span>
              ) : (
                <span className="chat-hub-row-status is-muted">
                  {formatRoomKindLabel(room.kind)}
                </span>
              )}
            </div>
          </button>
        </div>
      </div>
    );
  }

  const newRoomTeamCount = useMemo(() => {
    const teamIds = new Set<string>();
    for (const id of newParticipantIds) {
      const a = agentsById.get(id);
      if (a) teamIds.add(a.team_id);
    }
    return teamIds.size;
  }, [agentsById, newParticipantIds]);

  const isClosedDrawerOpen =
    closedFooterOpen || (hasActiveSearch && !closedSearchDismissed);

  return (
    <div className="chat-hub-page comms-page">
      <div
        className="chat-hub-shell comms-shell"
        ref={shellRef}
        data-pane={pane}
      >
        {/* Left Rail: Rooms Sidebar */}
        <aside className="chat-hub-sidebar" aria-label="Agent rooms">
          <div className="chat-hub-toolbar-wrap">
            <div className="chat-hub-toolbar">
              <input
                type="search"
                className="field-input inbox-field-control chat-hub-search-input"
                aria-label="Search rooms"
                placeholder="Search rooms..."
                value={searchQuery}
                onChange={(e) => {
                  setSearchQuery(e.target.value);
                  setClosedSearchDismissed(false);
                }}
              />
              <button
                type="button"
                className="header-action is-primary"
                aria-label="New Room"
                title="New Room"
                disabled={activeOrgAgents.length === 0}
                onClick={openNewRoomModal}
              >
                <ActionIcon name="plus" />
                <span>New Room</span>
              </button>
            </div>
          </div>

          <div className="chat-hub-list" aria-label="Agent rooms list">
            <StaleDataBanner
              query={roomsQuery}
              message="Unable to refresh rooms"
            />
            {roomsQuery.isLoading ? (
              <div className="agent-chat-rail-empty">Loading rooms...</div>
            ) : roomsQuery.isError && !roomsQuery.data ? (
              <div className="agent-chat-rail-empty" role="alert">
                {roomsQuery.error instanceof ApiError
                  ? roomsQuery.error.message
                  : "Unable to load Agent Rooms."}
              </div>
            ) : bucket === "all" ? (
              needsInputRooms.length === 0 && activeRooms.length === 0 ? (
                <div className="agent-chat-rail-empty">
                  {closedRooms.length > 0
                    ? "No open rooms. Expand Closed below to view past rooms."
                    : hasActiveSearch
                      ? "No rooms match this search."
                      : "No agent rooms yet. Click + New Room to start one."}
                </div>
              ) : (
                <>
                  {needsInputRooms.length > 0 ? (
                    <section
                      className="chat-hub-group"
                      aria-label="Needs Input / Paused"
                    >
                      <div className="chat-hub-group-head">
                        <h2 className="chat-hub-group-label">
                          <span>Needs Input / Paused</span>
                          <span className="chat-hub-group-count">
                            {needsInputRooms.length}
                          </span>
                        </h2>
                        <button
                          type="button"
                          className="chat-hub-focus-btn"
                          aria-label="Focus Needs Input / Paused rooms"
                          onClick={() => handleBucketChange("needs_input")}
                        >
                          Focus
                        </button>
                      </div>
                      {needsInputRooms.map(renderRoomRow)}
                    </section>
                  ) : null}

                  {activeRooms.length > 0 ? (
                    <section className="chat-hub-group" aria-label="Active">
                      <div className="chat-hub-group-head">
                        <h2 className="chat-hub-group-label">
                          <span>Active</span>
                          <span className="chat-hub-group-count">
                            {activeRooms.length}
                          </span>
                        </h2>
                        <button
                          type="button"
                          className="chat-hub-focus-btn"
                          aria-label="Focus Active rooms"
                          onClick={() => handleBucketChange("active")}
                        >
                          Focus
                        </button>
                      </div>
                      {activeRooms.map(renderRoomRow)}
                    </section>
                  ) : null}
                </>
              )
            ) : (
              <section
                className="chat-hub-group"
                aria-label={
                  bucket === "needs_input"
                    ? "Needs Input / Paused"
                    : bucket === "active"
                      ? "Active"
                      : "Closed"
                }
              >
                <div className="chat-hub-group-head is-focused">
                  <h2 className="chat-hub-group-label">
                    <span>
                      {bucket === "needs_input"
                        ? "Needs Input / Paused"
                        : bucket === "active"
                          ? "Active"
                          : "Closed"}
                    </span>
                    <span className="chat-hub-group-count">
                      {visibleMainRooms.length}
                    </span>
                  </h2>
                  <button
                    type="button"
                    className="chat-hub-focus-btn is-active"
                    aria-label="Show all rooms"
                    onClick={() => handleBucketChange("all")}
                  >
                    Show all
                  </button>
                </div>
                {visibleMainRooms.length === 0 ? (
                  <div className="agent-chat-rail-empty">
                    No rooms match this filter.
                  </div>
                ) : (
                  visibleMainRooms.map(renderRoomRow)
                )}
              </section>
            )}
          </div>

          {/* Collapsible Closed footer at bottom */}
          {bucket !== "closed" && closedRooms.length > 0 ? (
            <div
              className={`chat-hub-snoozed-footer chat-hub-archived-footer${
                isClosedDrawerOpen ? " is-open" : ""
              }${hasActiveSearch ? " is-search-active" : ""}`}
              aria-label="Closed rooms"
            >
              <div className="chat-hub-snoozed-head">
                <button
                  type="button"
                  className="chat-hub-snoozed-toggle"
                  aria-expanded={isClosedDrawerOpen}
                  aria-controls={closedFooterListId}
                  onClick={() => {
                    if (hasActiveSearch) {
                      if (isClosedDrawerOpen) {
                        setClosedFooterOpen(false);
                        setClosedSearchDismissed(true);
                      } else {
                        setClosedSearchDismissed(false);
                      }
                    } else {
                      setClosedFooterOpen((open) => !open);
                    }
                  }}
                >
                  <span className="chat-hub-snoozed-toggle-left">
                    <svg
                      className={`chat-hub-snoozed-chevron${
                        isClosedDrawerOpen ? " is-open" : ""
                      }`}
                      width="12"
                      height="12"
                      viewBox="0 0 16 16"
                      fill="none"
                      aria-hidden="true"
                    >
                      <path
                        d="M6 4.25 10.25 8 6 11.75"
                        stroke="currentColor"
                        strokeWidth="1.5"
                        strokeLinecap="round"
                        strokeLinejoin="round"
                      />
                    </svg>
                    <span>Closed</span>
                    <span className="chat-hub-snoozed-count">
                      {closedRooms.length}
                    </span>
                  </span>
                </button>
                <button
                  type="button"
                  className="chat-hub-focus-btn"
                  aria-label="Focus Closed rooms"
                  onClick={() => handleBucketChange("closed")}
                >
                  Focus
                </button>
              </div>
              {isClosedDrawerOpen ? (
                <div
                  id={closedFooterListId}
                  className="chat-hub-snoozed-list"
                >
                  {closedRooms.map(renderRoomRow)}
                </div>
              ) : null}
            </div>
          ) : null}
        </aside>

        {/* Right Pane: Live Multi-Agent Room */}
        <section
          className="chat-hub-main comms-room-pane"
          aria-label="Agent communication room"
        >
          <ConversationBackBar section="rooms" onBack={handleBackToRooms} />
          {!effectiveRoomId ? (
            <div className="comms-empty-stage">
              <h2>Agent Rooms</h2>
              <p>
                Structured multi-agent rooms for cross-team and intra-team
                coordination. Select a room or start a new one.
              </p>
              <button
                type="button"
                className="header-action is-primary"
                disabled={activeOrgAgents.length === 0}
                onClick={openNewRoomModal}
              >
                + New Room
              </button>
            </div>
          ) : detailQuery.isLoading && !detail ? (
            <div className="comms-empty-stage">
              <p>Loading room transcript...</p>
            </div>
          ) : detailQuery.isError && !detail ? (
            <div className="comms-empty-stage" role="alert">
              <p>
                {detailQuery.error instanceof ApiError
                  ? detailQuery.error.message
                  : "Unable to load communication room."}
              </p>
              <button
                type="button"
                className="btn btn-sm"
                onClick={() => void detailQuery.refetch()}
              >
                Retry
              </button>
            </div>
          ) : activeRoom && detail ? (
            <div className="comms-room-surface">
              {/* Room Header */}
              <header className="comms-room-header">
                <div className="comms-room-header-copy">
                  <div className="comms-room-title-row">
                    <h1 className="comms-room-title">{activeRoom.title}</h1>
                    <span className="pill comms-kind-pill">
                      {formatRoomKindLabel(activeRoom.kind)}
                    </span>
                    <span className={roomStatusPillClass(activeRoom.status)}>
                      {formatRoomStatusLabel(activeRoom.status)}
                    </span>
                    <span
                      className={`pill comms-turn-budget-pill${
                        isTurnLimitPaused ? " is-limit-hit" : ""
                      }`}
                    >
                      Turn {activeRoom.turn_count} / {activeRoom.turn_limit}
                    </span>
                    {isTurnLimitPaused ? (
                      <span className="pill comms-limit-hit-pill">
                        Limit Hit
                      </span>
                    ) : null}
                    {pendingQuestionIds.length > 0 &&
                    activeRoom.status !== "needs_owner_input" ? (
                      <button
                        type="button"
                        className="pill pill-blocked comms-turn-notice-pill"
                        aria-label={`Jump to unanswered question (${pendingQuestionIds.length} pending)`}
                        onClick={() =>
                          jumpToNotice("question", pendingQuestionIds)
                        }
                      >
                        {pendingQuestionIds.length === 1
                          ? "1 Question Pending"
                          : `${pendingQuestionIds.length} Questions Pending`}
                      </button>
                    ) : null}
                    {pendingApprovalCards.length > 0 ? (
                      <button
                        type="button"
                        className="pill pill-blocked comms-turn-notice-pill"
                        title={`Jump to pending approval (${pendingApprovalCards.length} pending)`}
                        aria-label={`Jump to pending approval (${pendingApprovalCards.length} pending)`}
                        onClick={() =>
                          jumpToNotice(
                            "approval",
                            pendingApprovalCards.map(approvalElementId),
                          )
                        }
                      >
                        {pendingApprovalCards.length === 1
                          ? "1 Approval Pending"
                          : `${pendingApprovalCards.length} Approvals Pending`}
                      </button>
                    ) : null}
                    {(Object.keys(TURN_NOTICES) as NoticeTurnStatus[]).map(
                      (status) => {
                        const ids = noticeTurnIds[status];
                        if (ids.length === 0) return null;
                        const jumpLabel = `Jump to ${status} turn (${ids.length} ${status})`;
                        return (
                          <button
                            key={status}
                            type="button"
                            className={`${TURN_NOTICES[status].pillClass} comms-turn-notice-pill is-${status}`}
                            title={jumpLabel}
                            aria-label={jumpLabel}
                            onClick={() => jumpToNotice(status, ids)}
                          >
                            {status === "failed"
                              ? `${ids.length} ${ids.length === 1 ? "Error" : "Errors"}`
                              : `${ids.length} ${TURN_NOTICES[status].label}`}
                          </button>
                        );
                      },
                    )}
                  </div>
                  {activeRoom.topic ? (
                    <p
                      className="comms-room-topic"
                      title={activeRoom.topic}
                      role="group"
                      aria-label="Room topic"
                      tabIndex={0}
                    >
                      {activeRoom.topic}
                    </p>
                  ) : null}
                </div>

                <div className="header-actions">
                  {activeRoom.parent_chat_session_id ? (
                    <button
                      type="button"
                      className="header-action"
                      onClick={() =>
                        void navigate({
                          to: "/chat",
                          search: { session: activeRoom.parent_chat_session_id },
                        })
                      }
                    >
                      <ActionIcon name="back" />
                      Back to Chat
                    </button>
                  ) : null}
                  {activeRoom.status === "active" ? (
                    <button
                      type="button"
                      className="header-action"
                      disabled={isBusyAction}
                      onClick={() => pauseMutation.mutate(activeRoom.id)}
                    >
                      <ActionIcon name="pause" />
                      Pause
                    </button>
                  ) : null}
                  {activeRoom.status === "paused" ||
                  activeRoom.status === "needs_owner_input" ? (
                    <button
                      type="button"
                      className="header-action is-primary"
                      disabled={isBusyAction}
                      onClick={() => continueMutation.mutate(activeRoom.id)}
                    >
                      <ActionIcon name="play" />
                      {isTurnLimitPaused
                        ? `Continue (+${CONTINUE_TURN_INCREMENT} turns)`
                        : "Resume"}
                    </button>
                  ) : null}
                  {activeRoom.status !== "closed" ? (
                    <>
                      <button
                        type="button"
                        className="header-action is-accent"
                        disabled={invitableAgents.length === 0}
                        onClick={() => {
                          setInviteAgentId(invitableAgents[0]?.id ?? "");
                          setInviteError(null);
                          setInviteOpen(true);
                        }}
                      >
                        <ActionIcon name="plus" />
                        Invite Agent
                      </button>
                      <button
                        type="button"
                        className="header-action is-danger"
                        disabled={isBusyAction}
                        onClick={() => {
                          setCloseConfirmRoomId(null);
                          closeMutation.mutate(activeRoom.id);
                        }}
                      >
                        <ActionIcon name="close" />
                        Close Room
                      </button>
                    </>
                  ) : null}
                </div>
              </header>

              {/* Only this region gives up height, so the composer below is never clipped */}
              <div className="comms-room-body">
                {/* Participant Strip */}
                <div
                  className="comms-participant-strip"
                  role="region"
                  aria-label="Room participants"
                  tabIndex={0}
                >
                  {participants.map((p) => {
                    const provenance = formatInviteProvenance(p);
                    return (
                      <div
                        key={p.agent_id}
                        className={`comms-participant-chip${speakerClass(p.agent_id)}`}
                        title={`${p.agent_name} (${formatAgentRoleLabel(p.agent_role)}, ${p.team_name}) · ${provenance}`}
                      >
                        <span
                          className="comms-participant-avatar"
                          aria-hidden="true"
                        >
                          {formatAgentInitials(p.agent_name)}
                        </span>
                        <div className="comms-participant-meta">
                          <div className="comms-participant-line1">
                            <span className="comms-participant-name">
                              {p.agent_name}
                            </span>
                            <span className="comms-role-badge">
                              {formatAgentRoleLabel(p.agent_role)}
                            </span>
                          </div>
                          <div className="comms-participant-line2">
                            <span>
                              {p.team_name}
                              {p.is_team_lead ? " lead" : ""}
                            </span>
                            <span>
                              {provenance}
                            </span>
                          </div>
                        </div>
                      </div>
                    );
                  })}
                </div>

                {/* Live Multi-Agent Transcript */}
                <div
                  ref={transcriptRef}
                  className="comms-transcript"
                  role="log"
                  aria-live="polite"
                  aria-label="Multi-agent transcript"
                  onScroll={handleTranscriptScroll}
                  onWheel={endNoticeJump}
                  onPointerDown={endNoticeJump}
                  onTouchStart={endNoticeJump}
                  onKeyDown={handleTranscriptKeyDown}
                >
                  <div
                    ref={transcriptContentRef}
                    className="comms-transcript-inner"
                  >
                  {transcriptTimeline.length === 0 &&
                  activeLiveTurns.length === 0 ? (
                    <div className="comms-transcript-empty">
                      No messages yet. Post a message below and @mention up to{" "}
                      {MAX_MENTIONS} participants to kick off the conversation.
                    </div>
                  ) : (
                    transcriptTimeline.map((entry) => {
                      if (entry.kind === "approval") {
                        return renderApprovalCard(entry.card);
                      }
                      if (entry.kind === "question") {
                        const { question } = entry;
                        return (
                          <InlineQuestionCard
                            key={`question-${question.id}`}
                            question={question}
                            className={speakerClass(
                              question.asked_by_agent_id,
                            ).trim()}
                            highlighted={question.id === linkedQuestionId}
                            onAnswer={questionActions.answer}
                            onDismiss={questionActions.dismiss}
                          />
                        );
                      }

                      if (entry.kind === "tool_failures") {
                        return renderRecoveredFailures(entry.failures);
                      }

                      // Persisted failed / interrupted / cancelled turn
                      if (entry.kind === "notice") {
                        const { turn } = entry;
                        const participant = participantsById.get(
                          turn.target_agent_id,
                        );
                        const displayName =
                          participant?.agent_name ?? turn.target_agent_name;
                        const status = turn.status as NoticeTurnStatus;
                        const notice = TURN_NOTICES[status];
                        const failedTools =
                          failedToolsByTurnId.get(turn.id) ?? [];
                        const endedAt =
                          turn.completed_at &&
                          parseTimestamp(turn.completed_at) !== null
                            ? turn.completed_at
                            : turn.created_at;
                        return (
                          <article
                            key={`turn-${turn.id}`}
                            id={`turn-${turn.id}`}
                            className={`comms-msg-card is-turn-notice is-turn-${status}${speakerClass(turn.target_agent_id)}`}
                            aria-label={`${notice.label} turn for ${displayName}`}
                          >
                            <div className="comms-msg-head">
                              <div className="comms-msg-sender">
                                <span
                                  className="comms-msg-avatar"
                                  aria-hidden="true"
                                >
                                  {formatAgentInitials(displayName)}
                                </span>
                                <strong className="comms-msg-name">
                                  {displayName}
                                </strong>
                                {participant ? (
                                  <>
                                    <span className="comms-role-badge">
                                      {formatAgentRoleLabel(participant.agent_role)}
                                    </span>
                                    <span className="comms-team-badge">
                                      {participant.team_name}
                                    </span>
                                  </>
                                ) : null}
                                <span className={notice.pillClass}>
                                  Turn {notice.label}
                                </span>
                              </div>
                              <span className="comms-msg-time">
                                {formatRelativeTime(endedAt)}
                              </span>
                            </div>
                            <p className="comms-turn-error-text">
                              {turn.error_message || notice.fallbackText}
                            </p>
                            {failedTools.length > 0 ? (
                              <FailedToolList tools={failedTools} />
                            ) : null}
                            {status !== "cancelled" || failedTools.length > 0 ? (
                              <CopyErrorButton
                                details={{
                                  title: `Turn ${notice.label}`,
                                  message:
                                    turn.error_message || notice.fallbackText,
                                  failedTools: toFailedToolDetails(failedTools),
                                  agentName: displayName,
                                  roomId: turn.room_id,
                                  turnId: turn.id,
                                  timestamp: endedAt,
                                }}
                              />
                            ) : null}
                          </article>
                        );
                      }

                      const msg = entry.message;
                      const isOwner = msg.sender_kind === "owner";
                      const isSystem = msg.sender_kind === "system";
                      const senderParticipant = msg.sender_agent_id
                        ? participantsById.get(msg.sender_agent_id)
                        : undefined;
                      const senderName = isOwner
                        ? "You"
                        : isSystem
                          ? "System"
                          : (msg.sender_name ??
                            senderParticipant?.agent_name ??
                            "Agent");
                      const mentionedIds = msg.mentioned_agent_ids ?? [];
                      const persistedTools = parsePersistedTools(
                        msg.tool_summary_json,
                      );

                      return (
                        <article
                          key={msg.id}
                          className={`comms-msg-card ${
                            isOwner
                              ? "is-owner"
                              : isSystem
                                ? "is-system"
                                : `is-agent${speakerClass(msg.sender_agent_id)}`
                          }`}
                          aria-label={`${senderName} message`}
                        >
                          <div className="comms-msg-head">
                            <div className="comms-msg-sender">
                              {!isSystem ? (
                                <span
                                  className={`comms-msg-avatar${
                                    isOwner ? " is-owner" : ""
                                  }`}
                                  aria-hidden="true"
                                >
                                  {isOwner
                                    ? "YOU"
                                    : formatAgentInitials(senderName)}
                                </span>
                              ) : null}
                              <strong className="comms-msg-name">
                                {senderName}
                              </strong>
                              {isOwner ? (
                                <span className="comms-owner-pill">Owner</span>
                              ) : null}
                              {senderParticipant ? (
                                <>
                                  <span className="comms-role-badge">
                                    {formatAgentRoleLabel(
                                      senderParticipant.agent_role,
                                    )}
                                  </span>
                                  <span className="comms-team-badge">
                                    {senderParticipant.team_name}
                                  </span>
                                </>
                              ) : null}
                              {msg.model ? (
                                <span className="ticket-id comms-model-badge">
                                  {formatModelDisplayLabel(msg.model)}
                                </span>
                              ) : null}
                            </div>
                            <span className="comms-msg-time">
                              {formatRelativeTime(msg.created_at)}
                            </span>
                          </div>

                          {mentionedIds.length > 0 ? (
                            <div
                              className="comms-mention-row"
                              aria-label="Mentioned agents"
                            >
                              {mentionedIds.map((agentId) => {
                                const target =
                                  participantsById.get(agentId) ??
                                  agentsById.get(agentId);
                                const label = target
                                  ? "agent_name" in target
                                    ? target.agent_name
                                    : target.name
                                  : agentId;
                                return (
                                  <span
                                    key={agentId}
                                    className="comms-mention-pill"
                                  >
                                    @{label}
                                  </span>
                                );
                              })}
                            </div>
                          ) : null}

                          {persistedTools.length > 0 ? (
                            <div
                              className="comms-tool-cards"
                              aria-label="Message tool activity"
                            >
                              {persistedTools.map((tool, idx) => (
                                <div
                                  key={`${tool.toolName}-${idx}`}
                                  className={`comms-tool-card ${
                                    tool.succeeded ? "is-succeeded" : "is-failed"
                                  }`}
                                >
                                  <ToolName toolName={tool.toolName} />
                                  {tool.succeeded ? null : (
                                    <span className="comms-tool-state">Failed</span>
                                  )}
                                  {tool.summary ? (
                                    <span className="comms-tool-summary">
                                      {tool.summary}
                                    </span>
                                  ) : null}
                                </div>
                              ))}
                              {persistedTools.some((t) => !t.succeeded) ? (
                                <CopyErrorButton
                                  details={{
                                    title: "Tool call failed",
                                    failedTools: toFailedToolDetails(
                                      persistedTools.filter((t) => !t.succeeded),
                                    ),
                                    agentName: senderName,
                                    roomId: msg.room_id,
                                    turnId: turnIdByMessageId.get(msg.id),
                                    timestamp: msg.created_at,
                                  }}
                                />
                              ) : null}
                            </div>
                          ) : null}

                          <div className="comms-msg-body">
                            <SafeMarkdown content={msg.content} />
                          </div>
                        </article>
                      );
                    })
                  )}

                  {/* Live Streaming Turns, and ended ones until the room shows how they ended */}
                  {activeLiveTurns.map((turn) => {
                    const participant = participantsById.get(turn.targetAgentId);
                    const displayName =
                      participant?.agent_name ?? turn.targetAgentName;
                    const { endedAs } = turn;
                    const turnApprovals = endedAs
                      ? []
                      : approvalCards.filter(
                          (card) => card.turnId === turn.turnId,
                        );
                    const toolCalls = endedAs
                      ? turn.toolCalls.filter((t) => t.status !== "running")
                      : turn.toolCalls;
                    const isAwaitingApproval = turnApprovals.some(
                      (card) => card.status === "pending",
                    );
                    return (
                      <article
                        key={`live-${turn.turnId}`}
                        className={`comms-msg-card is-agent${endedAs ? "" : " is-streaming"}${speakerClass(turn.targetAgentId)}`}
                        aria-label={`${endedAs ? "Ended" : "Live"} response from ${displayName}`}
                      >
                        <div className="comms-msg-head">
                          <div className="comms-msg-sender">
                            {isAwaitingApproval || endedAs ? null : (
                              <span
                                className="chat-hub-row-spinner"
                                aria-hidden="true"
                              >
                                <svg
                                  width="13"
                                  height="13"
                                  viewBox="0 0 16 16"
                                  fill="none"
                                >
                                  <circle
                                    cx="8"
                                    cy="8"
                                    r="5.5"
                                    stroke="currentColor"
                                    strokeOpacity="0.25"
                                    strokeWidth="2"
                                  />
                                  <path
                                    d="M13.5 8a5.5 5.5 0 0 0-5.5-5.5"
                                    stroke="currentColor"
                                    strokeWidth="2"
                                    strokeLinecap="round"
                                  />
                                </svg>
                              </span>
                            )}
                            <strong className="comms-msg-name">
                              {displayName}
                            </strong>
                            {participant ? (
                              <>
                                <span className="comms-role-badge">
                                  {formatAgentRoleLabel(participant.agent_role)}
                                </span>
                                <span className="comms-team-badge">
                                  {participant.team_name}
                                </span>
                              </>
                            ) : null}
                            {endedAs ? (
                              <span
                                className={
                                  endedAs === "completed"
                                    ? "pill"
                                    : TURN_NOTICES[endedAs].pillClass
                                }
                              >
                                {endedAs === "completed"
                                  ? "Completed"
                                  : TURN_NOTICES[endedAs].label}
                              </span>
                            ) : isAwaitingApproval ? (
                              <span className="pill pill-blocked">
                                Awaiting Approval
                              </span>
                            ) : (
                              <span className="pill pill-running">
                                Responding…
                              </span>
                            )}
                          </div>
                        </div>

                        {toolCalls.length > 0 ? (
                          <div
                            className="comms-tool-cards"
                            aria-label="Live tool activity"
                          >
                            {toolCalls.map((tool) => (
                              <div
                                key={tool.callId}
                                className={`comms-tool-card is-${tool.status}`}
                              >
                                <ToolName toolName={tool.toolName} />
                                <span className="comms-tool-state">
                                  {tool.status === "running"
                                    ? "Running"
                                    : tool.status === "succeeded"
                                      ? "Done"
                                      : "Failed"}
                                </span>
                                {tool.summary ? (
                                  <span className="comms-tool-summary">
                                    {tool.summary}
                                  </span>
                                ) : null}
                              </div>
                            ))}
                          </div>
                        ) : null}

                        <div className="comms-msg-body">
                          {turn.streamingText ? (
                            <SafeMarkdown
                              content={turn.streamingText}
                              isStreaming={!endedAs}
                            />
                          ) : (
                            <p className="comms-streaming-placeholder">
                              {isAwaitingApproval
                                ? "Paused until you decide."
                                : "Thinking…"}
                            </p>
                          )}
                        </div>

                        {turnApprovals.map(renderApprovalCard)}
                      </article>
                    );
                  })}

                  {queuedTurns.length > 0 ? (
                    <div
                      className="comms-queued-strip"
                      aria-label="Queued agent turns"
                    >
                      <span>Queued next:</span>
                      {queuedTurns.map((t) => (
                        <span key={t.id} className="comms-mention-pill">
                          @{t.target_agent_name}
                        </span>
                      ))}
                    </div>
                  ) : null}
                  </div>
                </div>

              </div>

              {/* Pinned as one block, so the composer can never cover the banner's buttons */}
              <div className="comms-bottom-dock">
                <StaleDataBanner
                  query={detailQuery}
                  message="Unable to refresh this room"
                  className="comms-action-error"
                  roomId={activeRoom.id}
                />
                {activeActionError ? (
                  <ErrorBanner
                    className="comms-action-error"
                    details={{
                      title: ROOM_ACTION_ERROR_TITLES[activeActionError.kind],
                      message: activeActionError.message,
                      roomId: activeRoom.id,
                      timestamp: activeActionError.at,
                    }}
                    retryDisabled={isBusyAction}
                    onRetry={activeActionError.retry}
                    onDismiss={() => clearRoomActionError(activeRoom.id)}
                  />
                ) : null}
                {/* Pause / Escalation Banner — docked directly below transcript and above composer */}
                {activeRoom.status === "paused" ||
                activeRoom.status === "needs_owner_input" ? (
                  <div
                    className={`comms-pause-banner${
                      activeRoom.status === "needs_owner_input"
                        ? " is-needs-input"
                        : isTurnLimitPaused
                          ? " is-limit-hit"
                          : ""
                    }`}
                    role="status"
                    aria-label="Room attention banner"
                  >
                    <div className="comms-pause-banner-copy">
                      <div className="comms-pause-banner-title-row">
                        <strong>
                          {activeRoom.status === "needs_owner_input"
                            ? "Owner input requested"
                            : isTurnLimitPaused
                              ? "Auto-paused at turn limit"
                              : "Room paused"}
                        </strong>
                        {activeRoom.status === "needs_owner_input" ? (
                          <span className="comms-pause-banner-hint">
                            Posting below also resumes this room.
                          </span>
                        ) : null}
                      </div>
                      <p role="group" aria-label="Pause reason" tabIndex={0}>
                        {activeRoom.pause_reason ??
                          (activeRoom.status === "needs_owner_input"
                            ? "An agent escalated this discussion for your input."
                            : "Automated agent turns are currently paused.")}
                      </p>
                    </div>
                    <div className="comms-pause-banner-actions">
                      {pendingQuestionIds.length > 0 ? (
                        <button
                          type="button"
                          className="header-action is-accent"
                          onClick={() =>
                            jumpToNotice("question", pendingQuestionIds)
                          }
                        >
                          Answer question
                        </button>
                      ) : activeRoom.escalation_card_id ? (
                        <button
                          type="button"
                          className="header-action is-accent"
                          onClick={() =>
                            void navigate({
                              to: "/inbox",
                              search: { card: activeRoom.escalation_card_id },
                            })
                          }
                        >
                          View Decision Card
                        </button>
                      ) : null}
                      <button
                        type="button"
                        className="header-action"
                        disabled={isBusyAction}
                        onClick={() => continueMutation.mutate(activeRoom.id)}
                      >
                        {isTurnLimitPaused
                        ? `Continue (+${CONTINUE_TURN_INCREMENT} turns)`
                        : "Resume"}
                      </button>
                    </div>
                  </div>
                ) : null}

                {isConfirmingClose ? (
                  <div
                    className="chat-rollback-confirm"
                    role="alertdialog"
                    aria-labelledby={`${closeConfirmId}-title`}
                    aria-describedby={`${closeConfirmId}-text`}
                    onKeyDown={(event) => {
                      if (event.key !== "Escape") return;
                      event.preventDefault();
                      event.stopPropagation();
                      dismissCloseConfirm();
                    }}
                  >
                    <div className="chat-rollback-copy">
                      <strong id={`${closeConfirmId}-title`}>
                        Close this room permanently?
                      </strong>
                      <span id={`${closeConfirmId}-text`}>
                        Its agents stop, and it takes no more messages. The
                        transcript stays readable.
                      </span>
                    </div>
                    <div className="chat-rollback-actions">
                      <button
                        ref={keepOpenBtnRef}
                        type="button"
                        className="btn btn-sm btn-ghost"
                        onClick={dismissCloseConfirm}
                      >
                        Keep Open
                      </button>
                      <button
                        type="button"
                        className="inbox-btn inbox-btn-warning roster-btn-sm"
                        disabled={isBusyAction}
                        onClick={() => {
                          // The composer goes with the room, so it does not get the focus.
                          setCloseConfirmRoomId(null);
                          closeMutation.mutate(activeRoom.id);
                        }}
                      >
                        Close Permanently
                      </button>
                    </div>
                  </div>
                ) : null}

                {/* Unified Chime-In Composer (matches personal /chat without context management) */}
                {activeRoom.status !== "closed" ? (
                  (() => {
                    const trimmedDraft = trimMessage(activeDraft);
                    const draftIsRoomCommand =
                      /^\/(pause|continue|close|help|skills)$/i.test(
                        trimmedDraft,
                      );
                    const draftMentionProblem = mentionProblem(
                      trimmedDraft,
                      activeParticipants,
                      knownRoomMentionAgents,
                    );
                    const sendDisabled =
                      isSendingInActiveRoom ||
                      draftBytes === 0 ||
                      draftBytes > MAX_MESSAGE_BYTES ||
                      (activeRoom.status === "paused" && !draftIsRoomCommand) ||
                      (draftIsRoomCommand && isBusyAction) ||
                      draftMentionProblem !== null;

                    return (
                      <ChatComposer
                        wrapRef={composerWrapRef}
                        textareaRef={composerRef}
                        formLabel="Chime in to room"
                        textareaLabel="Room message"
                        placeholder={
                          activeRoom.status === "paused"
                            ? "Room is paused — type /continue to resume or /close to close room"
                            : "Message the room — type @ to mention an agent, or / for commands"
                        }
                        value={activeDraft}
                        valueBytes={draftBytes}
                        disabled={isSendingInActiveRoom}
                        onCaretChange={setComposerCaret}
                        onValueChange={(nextVal, caret) => {
                          setRoomDraft(activeRoom.id, nextVal);
                          setComposerCaret(caret);
                          // Forget a closed query once the text it covered is gone.
                          if (
                            mentionDismissal &&
                            !nextVal.startsWith(
                              `@${mentionDismissal.query}`,
                              mentionDismissal.start,
                            )
                          ) {
                            setMentionDismissal(null);
                          }
                          if (slashDismissedDraft !== null) {
                            setSlashDismissedDraft(null);
                          }
                          if (
                            slashPaletteManualOpen &&
                            !/(?:^|\s)\/[a-zA-Z0-9_.:-]*$/.test(
                              nextVal.slice(0, caret),
                            )
                          ) {
                            setSlashPaletteManualOpen(false);
                          }
                        }}
                        onKeyDown={handleComposerKeyDown}
                        onSubmit={handleSendMessage}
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
                              setSlashDismissedDraft(activeDraft);
                            } else {
                              setSlashDismissedDraft(null);
                              setSlashPaletteManualOpen(true);
                            }
                            // Commands was asked for explicitly, so a half-typed @ gives way.
                            dismissMentionQuery();
                            composerRef.current?.focus();
                          },
                        }}
                        mention={{
                          open: mentionPaletteOpen,
                          query: mentionQuery?.query ?? "",
                          entries: mentionEntries,
                          activeIndex: mentionActiveIndex,
                          note: mentionCapReached
                            ? `Max ${MAX_MENTIONS} mentions per message`
                            : undefined,
                          onActiveIndexChange: setMentionHighlight,
                          onSelect: applyMentionEntry,
                        }}
                        sendLabel={isSendingInActiveRoom ? "Sending..." : "Send"}
                        sendDisabled={sendDisabled}
                        notices={
                          <>
                            {activeCommandNotice ? (
                              <div
                                className="agent-chat-notice comms-command-notice"
                                role="status"
                              >
                                <span>{activeCommandNotice}</span>
                                <button
                                  type="button"
                                  className="inbox-banner-dismiss"
                                  aria-label="Dismiss command notice"
                                  onClick={() => clearCommandNotice(activeRoom.id)}
                                >
                                  ×
                                </button>
                              </div>
                            ) : null}
                            {draftMentionProblem ? (
                              <div className="form-error" role="alert">
                                {draftMentionProblem}
                              </div>
                            ) : null}
                          </>
                        }
                      />
                    );
                  })()
                ) : (
                  <div className="comms-closed-footer-note">
                    This room is closed. Transcript is read-only.
                  </div>
                )}
              </div>
            </div>
          ) : null}
        </section>
      </div>

      {/* + New Room Modal */}
      {newRoomOpen ? (
        <ModalLayer
          labelledBy="new-comms-room-title"
          onDismiss={() => setNewRoomOpen(false)}
        >
          <form
            className="modal-dialog modal-dialog-wide"
            onSubmit={handleCreateRoomSubmit}
          >
            <div className="modal-head">
              <h2 id="new-comms-room-title" className="modal-title">
                New Agent Room
              </h2>
              <button
                type="button"
                className="btn btn-sm btn-ghost"
                onClick={() => setNewRoomOpen(false)}
              >
                Close
              </button>
            </div>

            <div className="modal-body">
              <div className="form-field">
                <label htmlFor="comms-new-title">Room Title</label>
                <input
                  id="comms-new-title"
                  className="field-input inbox-field-control"
                  placeholder="e.g. API Schema Rollout Sync"
                  value={newTitle}
                  onChange={(e) => setNewTitle(e.target.value)}
                  required
                />
              </div>

              <div className="form-field">
                <label htmlFor="comms-new-topic">Topic / Goal (optional)</label>
                <input
                  id="comms-new-topic"
                  className="field-input inbox-field-control"
                  placeholder="What should the agents align on?"
                  value={newTopic}
                  onChange={(e) => setNewTopic(e.target.value)}
                />
              </div>

              <div className="form-field">
                <div className="roster-label-row">
                  <label>Participants ({newParticipantIds.length} selected)</label>
                  {newParticipantIds.length > 0 ? (
                    <span className="pill">
                      {newRoomTeamCount > 1 ? "Cross-Team" : "Intra-Team"}
                    </span>
                  ) : null}
                </div>
                <div
                  className="comms-picker-grid"
                  role="group"
                  aria-label="Select room participants"
                >
                  {activeOrgAgents.map((agent) => {
                    const checked = newParticipantIds.includes(agent.id);
                    return (
                      <label
                        key={agent.id}
                        className={`comms-picker-option${
                          checked ? " is-selected" : ""
                        }`}
                      >
                        <input
                          type="checkbox"
                          checked={checked}
                          onChange={() => toggleNewParticipant(agent.id)}
                        />
                        <span className="comms-picker-copy">
                          <span className="comms-picker-name">
                            {agent.name}
                          </span>
                          <span className="comms-picker-meta">
                            {formatAgentRoleLabel(agent.role)} ·{" "}
                            {agent.team_name}
                          </span>
                          {sharedAgentNames.has(mentionNameKey(agent.name)) ? (
                            <span className="comms-picker-id">{agent.id}</span>
                          ) : null}
                        </span>
                      </label>
                    );
                  })}
                </div>
              </div>

              <div className="form-field">
                <label htmlFor="comms-new-initial-msg">
                  Opening Message (optional)
                </label>
                <textarea
                  id="comms-new-initial-msg"
                  className="field-input inbox-field-control"
                  rows={2}
                  placeholder="Kick off the discussion — @name mentions a participant"
                  value={newInitialMessage}
                  onChange={(e) => setNewInitialMessage(e.target.value)}
                  {...messageLengthAria(
                    newInitialMessageBytes,
                    "comms-new-initial-msg-length",
                  )}
                />
              </div>

              <MessageLengthNotice
                id="comms-new-initial-msg-length"
                bytes={newInitialMessageBytes}
              />

              {newMentionProblem ? (
                <div className="form-error" role="alert">
                  {newMentionProblem}
                </div>
              ) : null}

              {newRoomError ? (
                <div className="form-error" role="alert">
                  {newRoomError}
                </div>
              ) : null}
            </div>

            <div className="modal-footer">
              <button
                type="button"
                className="inbox-btn"
                onClick={() => setNewRoomOpen(false)}
              >
                Cancel
              </button>
              <button
                type="submit"
                className="inbox-btn inbox-btn-primary"
                disabled={
                  createRoomMutation.isPending ||
                  newMentionProblem !== null ||
                  isNewInitialMessageTooLong
                }
              >
                {createRoomMutation.isPending ? "Creating…" : "Create Room"}
              </button>
            </div>
          </form>
        </ModalLayer>
      ) : null}

      {/* + Invite Agent Modal */}
      {inviteOpen && activeRoom ? (
        <ModalLayer
          labelledBy="invite-comms-participant-title"
          onDismiss={() => setInviteOpen(false)}
        >
          <form
            className="modal-dialog"
            onSubmit={(e) => {
              e.preventDefault();
              if (!inviteAgentId || inviteMutation.isPending) return;
              inviteMutation.mutate({
                roomId: activeRoom.id,
                agentId: inviteAgentId,
              });
            }}
          >
            <div className="modal-head">
              <h2
                id="invite-comms-participant-title"
                className="modal-title"
              >
                Invite Agent to Room
              </h2>
              <button
                type="button"
                className="btn btn-sm btn-ghost"
                onClick={() => setInviteOpen(false)}
              >
                Close
              </button>
            </div>
            <div className="modal-body">
              <div className="form-field">
                <label htmlFor="comms-invite-select">Active Agent</label>
                <select
                  id="comms-invite-select"
                  className="field-select inbox-field-control"
                  value={inviteAgentId}
                  onChange={(e) => setInviteAgentId(e.target.value)}
                >
                  {invitableAgents.map((a) => (
                    <option key={a.id} value={a.id}>
                      {a.name} — {formatAgentRoleLabel(a.role)} ({a.team_name})
                      {sharedAgentNames.has(mentionNameKey(a.name))
                        ? ` · ${a.id}`
                        : ""}
                    </option>
                  ))}
                </select>
              </div>
              {inviteError ? (
                <div className="form-error" role="alert">
                  {inviteError}
                </div>
              ) : null}
            </div>
            <div className="modal-footer">
              <button
                type="button"
                className="inbox-btn"
                onClick={() => setInviteOpen(false)}
              >
                Cancel
              </button>
              <button
                type="submit"
                className="inbox-btn inbox-btn-primary"
                disabled={!inviteAgentId || inviteMutation.isPending}
              >
                {inviteMutation.isPending ? "Inviting…" : "Invite Agent"}
              </button>
            </div>
          </form>
        </ModalLayer>
      ) : null}
    </div>
  );
}
