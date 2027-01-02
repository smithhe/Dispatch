import type { AgentChatMessageItem, AgentQuestionItem } from "../../types";
import type { CommsRoomClosedCardState } from "./types";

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
