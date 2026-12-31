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

/** Follows the server's link when it names a chat or room, else builds one from the ids. */
export function conversationTarget(
  card: InboxCardItem,
): ConversationTarget | null {
  const [path, query = ""] = (card.deep_link_url ?? "").split("?", 2);
  const params = new URLSearchParams(query);
  const question = params.get("question") ?? card.question_id;
  const linkedSession = path === "/chat" ? params.get("session") : null;
  if (linkedSession) {
    return { surface: "chat", search: { session: linkedSession, question } };
  }
  const linkedRoom = path === "/comms" ? params.get("room") : null;
  if (linkedRoom) {
    return { surface: "comms", search: { room: linkedRoom, question } };
  }
  if (card.chat_session_id) {
    return {
      surface: "chat",
      search: { session: card.chat_session_id, question },
    };
  }
  if (card.comms_room_id) {
    return { surface: "comms", search: { room: card.comms_room_id, question } };
  }
  return null;
}
