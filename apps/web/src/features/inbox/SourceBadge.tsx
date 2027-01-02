import type { ConversationSource } from "../../lib/inboxConversation";

export function SourceBadge({ source }: { source: ConversationSource }) {
  return (
    <span className={`decision-source is-${source}`}>
      {source === "chat" ? "Chat" : "Agent Comms"}
    </span>
  );
}
