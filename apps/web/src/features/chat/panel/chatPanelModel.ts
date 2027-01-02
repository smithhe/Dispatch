import { ApiError } from "../../../api/client";
import type { SlashPaletteEntry } from "../../../components/ChatComposer";
import {
  formatAutonomyModeLabel,
  type ChatToolCallCardState,
  type DerivedTurnStatus,
} from "../../../lib/chatRuntime";
import type {
  FailedToolDetail,
  ReportedError,
} from "../../../lib/errorFormatting";
import { formatRuntimeLabel } from "../../../lib/format";
import { formatAgentRoleLabel } from "../../../lib/formatRole";
import { formatModelDisplayLabel } from "../../../lib/modelOptions";
import type {
  AgentChatMessageItem,
  AgentChatSessionDetailResponse,
  AgentChatSessionSummary,
  ChatContextUsage,
  ChatScopeKind,
  ChatSkillsCatalogResponse,
  OwnerAgentDetail,
} from "../../../types";

export const INITIAL_CHAT_HISTORY_PAGE_SIZE = 30;

export const FALLBACK_CHAT_SKILLS_CATALOG: ChatSkillsCatalogResponse = {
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

export const SEND_CHAT_TURN_MUTATION_KEY = ["chat-create-turn"] as const;
export const MARK_READ_DEBOUNCE_MS = 750;
export const TERMINAL_REFETCH_RETRY_DELAYS_MS = [250, 750] as const;

export const STREAM_ERROR_MESSAGE =
  "Live updates disconnected. New replies will not appear until you reconnect.";

export const SLASH_TRIGGER_PATTERN = /(?:^|\s)\/([a-zA-Z0-9_.:-]*)$/;
export const SLASH_TRAILING_PATTERN = /(?:^|\s)\/[a-zA-Z0-9_.:-]*$/;
export const SLASH_REPLACE_PATTERN = /(^|\s)\/[a-zA-Z0-9_.:-]*$/;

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

export type ChatActionKind =
  | "rename"
  | "pin"
  | "snooze"
  | "archive"
  | "interrupt"
  | "steer"
  | "compact"
  | "rollback";

export const ACTION_ERROR_TITLES: Record<ChatActionKind, string> = {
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
export interface ChatActionError extends ReportedError {
  kind: ChatActionKind;
  turnId?: string;
  retry?: () => void;
}

/** A turn that ended without a saved agent message, so it is shown from its events. */
export interface TerminalBubble {
  turnId: string;
  status: DerivedTurnStatus;
  text?: string;
  error?: string;
  endedAt?: string;
}

export interface TurnActionVariables {
  requestOrgId: string | null;
  sessionId: string;
  turnId: string;
}

export interface UpdateSessionVariables {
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

export interface TelemetrySnapshot {
  asOfSeq: number;
  contextUsageAsOfSeq: number;
  contextUsage: ChatContextUsage | null;
  subAgents: NonNullable<AgentChatSessionDetailResponse["sub_agents"]>;
}

export interface LocalApprovalOverride {
  status: "approved" | "rejected";
  reason?: string;
}

export interface SessionTurnTarget {
  sessionId: string;
  turnId: string;
}

export interface FocusComposerRequest {
  sessionId: string;
  seq: number;
}

export interface FailedSendState {
  id: number;
  error: unknown;
  submittedAt: number;
  content: string;
}

export function formatScopeLabel(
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

export function formatAgentOptionLabel(agent: OwnerAgentDetail): string {
  const parts = [agent.name, formatAgentRoleLabel(agent.role)];
  const runtimeParts = [formatRuntimeLabel(agent.runtime)];
  if (agent.model) {
    runtimeParts.push(formatModelDisplayLabel(agent.model));
  }
  const suffix = agent.status === "disabled" ? " — disabled" : "";
  return `${parts.join(" · ")} (${runtimeParts.join(" · ")})${suffix}`;
}

export function formatMessageStatusLabel(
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

export function formatTurnStatusLabel(status: DerivedTurnStatus): string {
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

export function turnStatusPillClass(status: DerivedTurnStatus): string {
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

export function compareChatSessions(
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

export function updateActionKind(
  variables: UpdateSessionVariables,
): ChatActionKind {
  if (variables.title !== undefined) return "rename";
  if (variables.pinned !== undefined) return "pin";
  if (variables.status !== undefined) return "archive";
  return "snooze";
}

export function failedToolDetails(
  tools: readonly ChatToolCallCardState[] | undefined,
): FailedToolDetail[] {
  return (tools ?? [])
    .filter((tool) => tool.status === "failed")
    .map((tool) => ({
      toolName: tool.displayName,
      reason: tool.completedSummary,
    }));
}

export function sendFlightKey(
  requestOrgId: string | null,
  sessionId: string,
): string {
  return `${requestOrgId ?? ""}:${sessionId}`;
}

export function isPotentiallyDetachedSendError(error: unknown): boolean {
  return !(
    error instanceof ApiError &&
    error.status >= 400 &&
    error.status < 500 &&
    error.status !== 408
  );
}

export function truncatePreview(
  text: string | undefined,
  maxLen = 120,
): string {
  if (!text) return "";
  const compact = text.replace(/\s+/g, " ").trim();
  if (compact.length <= maxLen) return compact;
  return `${compact.slice(0, maxLen - 1)}…`;
}

export function formatSessionMeta(
  activeSession: AgentChatSessionSummary | null,
): string {
  if (!activeSession) return "";
  return [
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
    .join(" · ");
}

export function buildSlashCatalogEntries(
  catalog: ChatSkillsCatalogResponse,
): SlashPaletteEntry[] {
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
}

export function filterSlashEntries(
  entries: readonly SlashPaletteEntry[],
  query: string,
): SlashPaletteEntry[] {
  const q = query.trim().toLowerCase();
  if (!q) return [...entries];
  return entries.filter(
    (entry) =>
      entry.name.toLowerCase().includes(q) ||
      entry.description.toLowerCase().includes(q),
  );
}
