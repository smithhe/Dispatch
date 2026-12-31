import type { InboxCardItem } from "../types";

export type ConversationSource = "chat" | "comms";

/** Where the owner answers a card that came out of a conversation. */
export type ConversationTarget =
  | { surface: "chat"; search: { session: string; question?: string } }
  | { surface: "comms"; search: { room: string; question?: string } };

/**
 * The conversation that takes the owner's answer, or `null` for a card decided in
 * the Inbox itself: ticket work, and room cards with no open question to answer there.
 */
export function conversationSource(
  card: InboxCardItem,
): ConversationSource | null {
  if (card.source_kind === "chat") return "chat";
  if (card.source_kind === "comms" && card.question_id) return "comms";
  return null;
}

/**
 * Where a card's conversation lives, from the server's link or else the card's ids.
 * Anything tied to a room opens in that room, never in the chat that started it.
 */
export function conversationTarget(
  card: InboxCardItem,
): ConversationTarget | null {
  const [path, query = ""] = (card.deep_link_url ?? "").split("?", 2);
  const params = new URLSearchParams(query);
  const question = params.get("question") ?? card.question_id;
  if (card.source_kind === "chat") {
    const linkedSession = path === "/chat" ? params.get("session") : null;
    const session = linkedSession ?? card.chat_session_id;
    return session ? { surface: "chat", search: { session, question } } : null;
  }
  const linkedRoom = path === "/comms" ? params.get("room") : null;
  const room = linkedRoom ?? card.comms_room_id;
  return room ? { surface: "comms", search: { room, question } } : null;
}
