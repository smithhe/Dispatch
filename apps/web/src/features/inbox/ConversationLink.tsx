import { Link } from "@tanstack/react-router";
import type { ConversationTarget } from "../../lib/inboxConversation";

export function ConversationLink({
  target,
  className,
}: {
  target: ConversationTarget;
  className: string;
}) {
  return (
    <Link
      className={className}
      to={target.surface === "chat" ? "/chat" : "/comms"}
      search={target.search}
    >
      {target.surface === "chat" ? "Open in Chat" : "Open in Comms"}
      <span aria-hidden="true">→</span>
    </Link>
  );
}
