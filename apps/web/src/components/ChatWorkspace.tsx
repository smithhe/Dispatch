import { useEffect, useRef, type RefObject } from "react";
import { Link } from "@tanstack/react-router";
import {
  useShellWorkspace,
  type ChatWorkspaceSection,
} from "../lib/chatWorkspace";
import { ActionIcon } from "./ActionIcon";
import { BrandMark } from "./BrandMark";
import { LiveUpdatesNotice } from "./LiveUpdatesNotice";

/** Below this width the workspace shows the list or the conversation, not both. */
const SINGLE_PANE_QUERY = "(max-width: 900px)";

const SECTIONS: readonly {
  id: ChatWorkspaceSection;
  label: string;
  context: string;
}[] = [
  {
    id: "direct",
    label: "Direct",
    context: "Direct 1:1 · Private chats with an agent",
  },
  {
    id: "groups",
    label: "Groups",
    context: "Group Chats · Multi-agent threads with you",
  },
  {
    id: "rooms",
    label: "Rooms",
    context: "Agent Rooms · Agents collaborating (observer view)",
  },
];

/**
 * Who is in the conversation: the solid dot is you, open dots are agents.
 * Rooms has no solid dot, because agents talk there while you observe.
 */
export function SectionGlyph({
  section,
  size = 16,
}: {
  section: ChatWorkspaceSection;
  size?: number;
}) {
  return (
    <svg
      className="chat-section-glyph"
      width={size}
      height={size}
      viewBox="0 0 16 16"
      fill="none"
      stroke="currentColor"
      strokeWidth="1.3"
      aria-hidden="true"
    >
      {section === "direct" ? (
        <>
          <path d="M6 8h3.6" />
          <circle cx="3.7" cy="8" r="2.3" fill="currentColor" stroke="none" />
          <circle cx="11.9" cy="8" r="2.2" />
        </>
      ) : (
        <>
          <path d="M6.9 5.5 5 9.2M9.1 5.5l1.9 3.7M6 11.2h4" />
          <circle
            cx="8"
            cy="3.6"
            r={section === "groups" ? 2.3 : 2.1}
            fill={section === "groups" ? "currentColor" : undefined}
            stroke={section === "groups" ? "none" : undefined}
          />
          <circle cx="3.9" cy="11.2" r="2.1" />
          <circle cx="12.1" cy="11.2" r="2.1" />
        </>
      )}
    </svg>
  );
}

function CountBadge({ count, label }: { count: number; label: string }) {
  if (count <= 0) return null;
  return (
    <span className="nav-badge" aria-label={label} title={label}>
      {count > 99 ? "99+" : count}
    </span>
  );
}

function needsAttention(count: number, singular: string, plural: string) {
  return count === 1
    ? `1 ${singular} needs attention`
    : `${count} ${plural} need attention`;
}

/**
 * Top of the workspace's left rail. The shell owns it, so it stays mounted (and keeps
 * keyboard focus) while the sections below it change.
 */
export function ChatWorkspaceHeader({
  section,
}: {
  section: ChatWorkspaceSection;
}) {
  const {
    backTarget,
    chatAttentionCount,
    commsAttentionCount,
    inboxAttentionCount,
    liveUpdates,
    orgName,
  } = useShellWorkspace();
  const context = SECTIONS.find(({ id }) => id === section)?.context;

  function sectionLinkProps(id: ChatWorkspaceSection) {
    const isActive = id === section;
    return {
      className: `chat-section-tab is-${id}${isActive ? " is-active" : ""}`,
      "aria-current": isActive ? ("page" as const) : undefined,
      // The router ignores extra search params, which would also mark Direct in Groups.
      activeOptions: { exact: true },
    };
  }

  return (
    <header className="chat-workspace-header">
      <div className="chat-escape-row">
        <Link
          to={backTarget.to}
          search={backTarget.search}
          className="chat-escape-link"
          title={`Back to ${backTarget.label}`}
          aria-label={`Dispatch: back to ${backTarget.label}`}
        >
          <ActionIcon name="back" />
          <BrandMark size={20} />
          <span className="chat-escape-name">Dispatch</span>
          {orgName ? (
            <span className="chat-escape-org" title={orgName}>
              {orgName}
            </span>
          ) : null}
        </Link>
        <Link to="/inbox" className="chat-escape-link chat-inbox-link">
          <span>Inbox</span>
          <CountBadge
            count={inboxAttentionCount}
            label={needsAttention(inboxAttentionCount, "item", "items")}
          />
        </Link>
      </div>

      <nav className="chat-section-tabs" aria-label="Chat workspace sections">
        <Link to="/chat" {...sectionLinkProps("direct")}>
          <SectionGlyph section="direct" />
          <span>Direct</span>
          <CountBadge
            count={chatAttentionCount}
            label={needsAttention(chatAttentionCount, "chat", "chats")}
          />
        </Link>
        <Link
          to="/chat"
          search={{ mode: "groups" }}
          {...sectionLinkProps("groups")}
        >
          <SectionGlyph section="groups" />
          <span>Groups</span>
        </Link>
        <Link to="/comms" {...sectionLinkProps("rooms")}>
          <SectionGlyph section="rooms" />
          <span>Rooms</span>
          <CountBadge
            count={commsAttentionCount}
            label={needsAttention(commsAttentionCount, "room", "rooms")}
          />
        </Link>
      </nav>

      <p className="chat-section-context" title={context}>
        {context}
      </p>
      <LiveUpdatesNotice health={liveUpdates} />
    </header>
  );
}

/** Narrow screens only: returns from a conversation to its list. */
export function ConversationBackBar({
  section,
  onBack,
}: {
  section: "direct" | "rooms";
  onBack: () => void;
}) {
  const label = section === "direct" ? "Direct" : "Rooms";
  const { liveUpdates } = useShellWorkspace();
  return (
    <div className="chat-back-bar">
      <button
        type="button"
        className="chat-back-btn"
        aria-label={`${label}: back to list`}
        onClick={onBack}
      >
        <ActionIcon name="back" />
        {label}
      </button>
      {/* A direct chat shows the state of its own stream. */}
      {section === "rooms" ? <LiveUpdatesNotice health={liveUpdates} /> : null}
      <span className="chat-back-context">
        <SectionGlyph section={section} />
        {section === "direct" ? "Private 1:1 chat" : "Observer view"}
      </span>
    </div>
  );
}

export type WorkspacePane = "list" | "conversation";

/**
 * On narrow screens the pane holding focus gets hidden when the other one opens.
 * Moves focus along, unless something in the new pane already took it.
 */
export function usePaneFocus(
  shellRef: RefObject<HTMLElement | null>,
  pane: WorkspacePane,
) {
  const previousPaneRef = useRef(pane);
  useEffect(() => {
    if (previousPaneRef.current === pane) return;
    previousPaneRef.current = pane;
    const shell = shellRef.current;
    if (!shell || !window.matchMedia?.(SINGLE_PANE_QUERY).matches) return;
    const [shown, target] =
      pane === "conversation"
        ? [".chat-hub-main", ".chat-back-btn"]
        : [".chat-hub-sidebar", ".chat-hub-row-select"];
    if (shell.querySelector(shown)?.contains(document.activeElement)) return;
    shell.querySelector<HTMLElement>(target)?.focus({ preventScroll: true });
  }, [pane, shellRef]);
}

/** Holds the place of group chats until they exist. */
export function GroupChatsPane({
  onStartDirectChat,
}: {
  onStartDirectChat: () => void;
}) {
  return (
    <div className="chat-hub-shell" data-pane="both">
      <aside className="chat-hub-sidebar" aria-label="Group chats">
        <p className="chat-groups-note">Group chats will appear here.</p>
      </aside>
      <section
        className="chat-hub-main chat-groups-stage"
        aria-labelledby="group-chats-title"
      >
        <div className="chat-groups-empty">
          <SectionGlyph section="groups" size={72} />
          <h1 id="group-chats-title">Group Chats</h1>
          <p>
            Conversations with you and several agents—whether you start them or
            your agents bring you in together—will live here, between your
            Direct 1:1 chats and the Agent Rooms where agents work among
            themselves.
          </p>
          <div className="chat-groups-actions">
            <button
              type="button"
              className="header-action is-primary"
              onClick={onStartDirectChat}
            >
              Start a Direct Chat
            </button>
            <Link to="/comms" className="header-action">
              Open Agent Rooms
            </Link>
          </div>
        </div>
      </section>
    </div>
  );
}
