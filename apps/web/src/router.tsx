import {
  createRootRoute,
  createRoute,
  createRouter,
  redirect,
  type RouterHistory,
} from "@tanstack/react-router";
import { ShellLayout } from "./components/ShellLayout";
import type { ChatHubBucket } from "./lib/chatRuntime";
import { resolveChatMode } from "./lib/chatWorkspace";
import type { TicketKind, TicketStage } from "./types";
import { AgentsTeamsView } from "./views/AgentsTeamsView";
import {
  AgentCommsView,
  type AgentCommsSearchParams,
  type CommsRoomBucket,
} from "./views/AgentCommsView";
import { BoardView, type BoardSearchParams } from "./views/BoardView";
import { ChatHubView, type ChatHubSearchParams } from "./views/ChatHubView";
import { DashboardView } from "./views/DashboardView";
import { InboxView } from "./views/InboxView";
import { ProductsView } from "./views/ProductsView";
import { ProjectsView } from "./views/ProjectsView";
import { SchedulesView } from "./views/SchedulesView";
import { SettingsView, type SettingsTab } from "./views/SettingsView";

const VALID_STAGES: readonly TicketStage[] = [
  "backlog",
  "ready",
  "in_progress",
  "blocked",
  "in_review",
  "done",
];

function parseOptionalString(value: unknown): string | undefined {
  if (typeof value !== "string") return undefined;
  const trimmed = value.trim();
  return trimmed.length > 0 ? trimmed : undefined;
}

function parseOptionalStage(value: unknown): TicketStage | undefined {
  if (typeof value !== "string") return undefined;
  return VALID_STAGES.includes(value as TicketStage)
    ? (value as TicketStage)
    : undefined;
}

function parseOptionalKind(value: unknown): TicketKind | undefined {
  if (value === "code" || value === "non_code") return value;
  return undefined;
}

function parseOptionalBool(value: unknown): boolean | undefined {
  if (value === true || value === "true" || value === "1") return true;
  return undefined;
}

const rootRoute = createRootRoute({
  component: ShellLayout,
});

const indexRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/",
  beforeLoad: () => {
    throw redirect({ to: "/board" });
  },
});

const dashboardRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/dashboard",
  component: DashboardView,
});

const boardRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/board",
  validateSearch: (search: Record<string, unknown>): BoardSearchParams => {
    const productId = parseOptionalString(search.productId);
    const projectId = parseOptionalString(search.projectId);
    const legacyGoalId = parseOptionalString(search.goalId);
    const hasLegacyGoalBookmark =
      legacyGoalId !== undefined && productId === undefined;

    return {
      ticket: parseOptionalString(search.ticket),
      productId: hasLegacyGoalBookmark
        ? projectId !== legacyGoalId
          ? projectId
          : undefined
        : productId,
      projectId: hasLegacyGoalBookmark ? legacyGoalId : projectId,
      agentId: parseOptionalString(search.agentId),
      stage: parseOptionalStage(search.stage),
      kind: parseOptionalKind(search.kind),
      blockedOnly: parseOptionalBool(search.blockedOnly),
      includeCompleted: parseOptionalBool(search.includeCompleted),
      q:
        typeof search.q === "string" && search.q.length > 0
          ? search.q
          : undefined,
    };
  },
  component: function BoardRouteComponent() {
    const search = boardRoute.useSearch();
    return <BoardView initialSearch={search} />;
  },
});

const VALID_CHAT_BUCKETS: readonly ChatHubBucket[] = [
  "all",
  "attention",
  "pinned",
  "active",
  "snoozed",
  "archived",
];

function parseOptionalChatBucket(value: unknown): ChatHubBucket | undefined {
  if (typeof value !== "string") return undefined;
  return VALID_CHAT_BUCKETS.includes(value as ChatHubBucket)
    ? (value as ChatHubBucket)
    : undefined;
}

const chatRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/chat",
  validateSearch: (search: Record<string, unknown>): ChatHubSearchParams => {
    const params: ChatHubSearchParams = {
      session: parseOptionalString(search.session),
      agentId: parseOptionalString(search.agentId),
      productId: parseOptionalString(search.productId),
      projectId: parseOptionalString(search.projectId),
      ticketId: parseOptionalString(search.ticketId),
      bucket: parseOptionalChatBucket(search.bucket),
      question: parseOptionalString(search.question),
    };
    // Direct is the default, so only Groups stays in the URL.
    const mode = resolveChatMode({ ...params, mode: search.mode });
    return { ...params, mode: mode === "groups" ? mode : undefined };
  },
  component: function ChatRouteComponent() {
    const search = chatRoute.useSearch();
    return <ChatHubView initialSearch={search} />;
  },
});

function parseOptionalCommsStatus(
  value: unknown,
): CommsRoomBucket | undefined {
  if (typeof value !== "string") return undefined;
  switch (value) {
    case "all":
    case "needs_input":
    case "active":
    case "closed":
      return value;
    case "paused":
    case "needs_owner_input":
      return "needs_input";
    default:
      return undefined;
  }
}

const commsRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/comms",
  validateSearch: (
    search: Record<string, unknown>,
  ): AgentCommsSearchParams => ({
    room: parseOptionalString(search.room),
    status: parseOptionalCommsStatus(search.status),
    question: parseOptionalString(search.question),
  }),
  component: function CommsRouteComponent() {
    const search = commsRoute.useSearch();
    return <AgentCommsView initialSearch={search} />;
  },
});

const inboxRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/inbox",
  validateSearch: (search: Record<string, unknown>): { card?: string } => ({
    card: parseOptionalString(search.card),
  }),
  component: function InboxRouteComponent() {
    const search = inboxRoute.useSearch();
    return <InboxView initialCardId={search.card} />;
  },
});

const agentsRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/agents",
  validateSearch: (
    search: Record<string, unknown>,
  ): { agentId?: string; configure?: string } => ({
    configure: parseOptionalString(search.configure),
    agentId: parseOptionalString(search.agentId),
  }),
  component: function AgentsRouteComponent() {
    const search = agentsRoute.useSearch();
    return (
      <AgentsTeamsView initialAgentId={search.configure ?? search.agentId} />
    );
  },
});

const goalsLegacyRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/goals",
  beforeLoad: () => {
    throw redirect({ to: "/projects" });
  },
});

const projectsRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/projects",
  validateSearch: (search: Record<string, unknown>): { productId?: string } => ({
    productId: parseOptionalString(search.productId),
  }),
  component: function ProjectsRouteComponent() {
    const search = projectsRoute.useSearch();
    return <ProjectsView initialProductId={search.productId} />;
  },
});

const routinesRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/routines",
  component: SchedulesView,
});

const schedulesLegacyRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/schedules",
  beforeLoad: () => {
    throw redirect({ to: "/routines" });
  },
});

const productsRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/products",
  component: ProductsView,
});

const VALID_SETTINGS_TABS: readonly SettingsTab[] = [
  "general",
  "hosts",
  "models",
  "linear",
  "system",
];

function parseOptionalSettingsTab(value: unknown): SettingsTab | undefined {
  if (typeof value !== "string") return undefined;
  if (value === "providers") return "hosts";
  return VALID_SETTINGS_TABS.includes(value as SettingsTab)
    ? (value as SettingsTab)
    : undefined;
}

const settingsRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/settings",
  validateSearch: (search: Record<string, unknown>): { tab?: SettingsTab } => ({
    tab: parseOptionalSettingsTab(search.tab),
  }),
  component: function SettingsRouteComponent() {
    const search = settingsRoute.useSearch();
    return <SettingsView initialTab={search.tab} />;
  },
});

const routeTree = rootRoute.addChildren([
  indexRoute,
  dashboardRoute,
  boardRoute,
  chatRoute,
  commsRoute,
  inboxRoute,
  agentsRoute,
  routinesRoute,
  schedulesLegacyRoute,
  goalsLegacyRoute,
  projectsRoute,
  productsRoute,
  settingsRoute,
]);

export function createAppRouter(history?: RouterHistory) {
  return createRouter({
    routeTree,
    history,
    defaultPreload: "intent",
  });
}

declare module "@tanstack/react-router" {
  interface Register {
    router: ReturnType<typeof createAppRouter>;
  }
}
