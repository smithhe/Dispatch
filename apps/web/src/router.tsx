import {
  createRootRoute,
  createRoute,
  createRouter,
  redirect,
  type RouterHistory,
} from "@tanstack/react-router";
import { ShellLayout } from "./components/ShellLayout";
import type { TicketKind, TicketStage } from "./types";
import { BoardView, type BoardSearchParams } from "./views/BoardView";
import { DashboardView } from "./views/DashboardView";
import { PlaceholderView } from "./views/PlaceholderView";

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
  validateSearch: (search: Record<string, unknown>): BoardSearchParams => ({
    ticket: parseOptionalString(search.ticket),
    projectId: parseOptionalString(search.projectId),
    goalId: parseOptionalString(search.goalId),
    agentId: parseOptionalString(search.agentId),
    stage: parseOptionalStage(search.stage),
    kind: parseOptionalKind(search.kind),
    blockedOnly: parseOptionalBool(search.blockedOnly),
    q:
      typeof search.q === "string" && search.q.length > 0
        ? search.q
        : undefined,
  }),
  component: function BoardRouteComponent() {
    const search = boardRoute.useSearch();
    return <BoardView initialSearch={search} />;
  },
});

const inboxRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/inbox",
  component: () => (
    <PlaceholderView
      title="Decision Inbox"
      description="Clarification questions, plan approvals, exact-plan infrastructure approvals, and execution hold reconciliations."
      nextMilestone="Ready for Decision Inbox interactive resolution cards in the upcoming milestone."
    />
  ),
});

const agentsRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/agents",
  component: () => (
    <PlaceholderView
      title="Agents & Teams"
      description="Persistent agent roster, reporting hierarchy, credential grants, and runtime bindings across Antigravity, Codex, and CursorCloud."
      nextMilestone="Agent Pulse is live on the Dashboard; full roster administration arrives in the next milestone."
    />
  ),
});

const goalsRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/goals",
  component: () => (
    <PlaceholderView
      title="Goals"
      description="Goal-scoped execution budgets, policy narrowing, and Stop Goal controls."
      nextMilestone="Active Goals & guardrail gauges are live on the Dashboard; goal creation and policy editors arrive next."
    />
  ),
});

const projectsRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/projects",
  component: () => (
    <PlaceholderView
      title="Projects"
      description="Project repository scopes, target environment tiers, and issue tracker status mappings."
      nextMilestone="Project filters are active on the Board; project policy editors arrive in the next milestone."
    />
  ),
});

const settingsRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/settings",
  component: () => (
    <PlaceholderView
      title="Settings"
      description="OIDC owner sessions, revocable worker tokens, object storage retention, and default execution guardrails."
      nextMilestone="Server capability and guardrail metadata are displayed in the sidebar and AI panel."
    />
  ),
});

const routeTree = rootRoute.addChildren([
  indexRoute,
  dashboardRoute,
  boardRoute,
  inboxRoute,
  agentsRoute,
  goalsRoute,
  projectsRoute,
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
