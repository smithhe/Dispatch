import type {
  AgentQuestionItem,
  CommsMessageItem,
  CommsTurnItem,
} from "../../types";
import { parseTimestamp } from "./commsPayload";
import type { CommsApprovalCardState } from "./roomApprovals";
import type { RecoveredToolFailures } from "./toolFailures";

export type TranscriptEntry =
  | { kind: "message"; message: CommsMessageItem }
  | { kind: "notice"; turn: CommsTurnItem }
  | { kind: "tool_failures"; failures: RecoveredToolFailures }
  | { kind: "approval"; card: CommsApprovalCardState }
  | { kind: "question"; question: AgentQuestionItem };

/**
 * Messages in `seq` order, with each ended turn's notice, recovered tool failure,
 * approval card, and question placed by time but never ahead of the message that
 * triggered its turn.
 */
export function buildTranscriptTimeline(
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
