import { createContext, useContext } from "react";
import type { LiveUpdatesHealth } from "./liveUpdates";

/** The three kinds of conversation in the full-page Chat workspace. */
export type ChatWorkspaceSection = "direct" | "groups" | "rooms";

export type ChatWorkspaceMode = "direct" | "groups";

/** Pages the Chat workspace can return to: every top-level page except Chat itself. */
const RETURN_PAGES = {
  "/dashboard": "Dashboard",
  "/board": "Board",
  "/inbox": "Inbox",
  "/agents": "Agents & Teams",
  "/routines": "Routines",
  "/projects": "Projects",
  "/products": "Products",
  "/settings": "Settings",
} as const;

export type ReturnPath = keyof typeof RETURN_PAGES;

export interface ReturnTarget {
  to: ReturnPath;
  label: string;
  /** Restores filters or an open ticket along with the page. */
  search: Record<string, unknown>;
}

export const DEFAULT_RETURN_TARGET: ReturnTarget = {
  to: "/dashboard",
  label: RETURN_PAGES["/dashboard"],
  search: {},
};

/** Null for any path the workspace must not return to, including `/chat` and `/comms`. */
export function returnTargetFor(
  pathname: string,
  search: Record<string, unknown>,
): ReturnTarget | null {
  const path = pathname.replace(/\/+$/, "");
  if (!Object.prototype.hasOwnProperty.call(RETURN_PAGES, path)) return null;
  const to = path as ReturnPath;
  return { to, label: RETURN_PAGES[to], search };
}

/** Search params that point at a particular Direct conversation, or a filtered list of them. */
const DIRECT_LINK_PARAMS = [
  "session",
  "agentId",
  "productId",
  "projectId",
  "ticketId",
  "question",
] as const;

/** Links to a conversation always open it, so they win over `mode=groups`. */
export function resolveChatMode(
  search: Partial<Record<string, unknown>>,
): ChatWorkspaceMode {
  if (search.mode !== "groups") return "direct";
  return DIRECT_LINK_PARAMS.some((param) => Boolean(search[param]))
    ? "direct"
    : "groups";
}

/** Null outside the Chat workspace. */
export function chatWorkspaceSection(
  pathname: string,
  search: Record<string, unknown>,
): ChatWorkspaceSection | null {
  switch (pathname.replace(/\/+$/, "")) {
    case "/chat":
      return resolveChatMode(search);
    case "/comms":
      return "rooms";
    default:
      return null;
  }
}

export const CHAT_WORKSPACE_TITLES: Record<ChatWorkspaceSection, string> = {
  direct: "Chat · Dispatch",
  groups: "Group Chats · Dispatch",
  rooms: "Agent Rooms · Dispatch",
};

export interface ShellWorkspaceContextValue {
  chatAttentionCount: number;
  commsAttentionCount: number;
  inboxAttentionCount: number;
  orgName?: string;
  /** Last page visited outside the Chat workspace. */
  backTarget: ReturnTarget;
  liveUpdates: LiveUpdatesHealth;
}

/** Live shell values for the Chat workspace, which hides the shell's own navigation. */
export const ShellWorkspaceContext = createContext<ShellWorkspaceContextValue>({
  chatAttentionCount: 0,
  commsAttentionCount: 0,
  inboxAttentionCount: 0,
  backTarget: DEFAULT_RETURN_TARGET,
  liveUpdates: "live",
});

export function useShellWorkspace(): ShellWorkspaceContextValue {
  return useContext(ShellWorkspaceContext);
}
