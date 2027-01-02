import type { NavSection } from "../../types";

export const NAV_ITEMS: readonly {
  id: NavSection;
  label: string;
  to:
    | "/dashboard"
    | "/board"
    | "/chat"
    | "/inbox"
    | "/agents"
    | "/routines"
    | "/projects"
    | "/products"
    | "/settings";
}[] = [
  { id: "dashboard", label: "Dashboard", to: "/dashboard" },
  { id: "board", label: "Board", to: "/board" },
  { id: "chat", label: "Chat", to: "/chat" },
  { id: "inbox", label: "Inbox", to: "/inbox" },
  { id: "agents", label: "Agents & Teams", to: "/agents" },
  { id: "routines", label: "Routines", to: "/routines" },
  { id: "projects", label: "Projects", to: "/projects" },
  { id: "products", label: "Products", to: "/products" },
  { id: "settings", label: "Settings", to: "/settings" },
];
