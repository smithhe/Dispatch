import { createMemoryHistory } from "@tanstack/react-router";
import { describe, expect, it } from "vitest";
import { createAppRouter } from "./router";

/** Loads a URL the way the browser would, returning the page and its settings. */
async function open(url: string) {
  const router = createAppRouter(
    createMemoryHistory({ initialEntries: [url] }),
  );
  await router.load();
  const search: Record<string, unknown> =
    router.state.matches.at(-1)?.search ?? {};
  return { pathname: router.state.location.pathname, search };
}

/** Opens `path` with each query, checking only the settings listed with it. */
function describeSearch(
  path: string,
  cases: [name: string, query: string, expected: Record<string, unknown>][],
) {
  describe(path, () => {
    it.each(cases)("%s: %s", async (_name, query, expected) => {
      const { pathname, search } = await open(`${path}${query}`);
      expect(pathname).toBe(path);
      for (const [key, value] of Object.entries(expected)) {
        expect({ [key]: search[key] }).toEqual({ [key]: value });
      }
    });
  });
}

describeSearch("/board", [
  [
    "has no filters by default",
    "",
    {
      ticket: undefined,
      productId: undefined,
      projectId: undefined,
      agentId: undefined,
      stage: undefined,
      kind: undefined,
      blockedOnly: undefined,
      includeCompleted: undefined,
      q: undefined,
    },
  ],
  [
    "reads every filter",
    "?ticket=tkt_1&productId=prod_1&projectId=proj_1&agentId=agent_1&stage=in_review&kind=non_code&blockedOnly=true&includeCompleted=true&q=export%20job",
    {
      ticket: "tkt_1",
      productId: "prod_1",
      projectId: "proj_1",
      agentId: "agent_1",
      stage: "in_review",
      kind: "non_code",
      blockedOnly: true,
      includeCompleted: true,
      q: "export job",
    },
  ],
  ["reads the backlog stage", "?stage=backlog", { stage: "backlog" }],
  ["reads the ready stage", "?stage=ready", { stage: "ready" }],
  ["reads the in-progress stage", "?stage=in_progress", { stage: "in_progress" }],
  ["reads the blocked stage", "?stage=blocked", { stage: "blocked" }],
  ["reads the done stage", "?stage=done", { stage: "done" }],
  ["reads the code kind", "?kind=code", { kind: "code" }],
  [
    "drops a stage and kind it does not know",
    "?stage=shipped&kind=epic",
    { stage: undefined, kind: undefined },
  ],
  [
    "treats anything but true as an unset switch",
    "?blockedOnly=false&includeCompleted=yes",
    { blockedOnly: undefined, includeCompleted: undefined },
  ],
  [
    "trims IDs and drops blank ones",
    "?ticket=%20tkt_1%20&agentId=%20%20",
    { ticket: "tkt_1", agentId: undefined },
  ],
  ["keeps the spaces of a text filter", "?q=%20export%20", { q: " export " }],
  ["drops an empty text filter", "?q=", { q: undefined }],
  [
    "reads a legacy goal as the project",
    "?goalId=proj_old",
    { projectId: "proj_old", productId: undefined },
  ],
  [
    "reads a legacy goal's project as the product",
    "?goalId=proj_old&projectId=prod_old",
    { projectId: "proj_old", productId: "prod_old" },
  ],
  [
    "does not read a repeated legacy goal as the product",
    "?goalId=proj_old&projectId=proj_old",
    { projectId: "proj_old", productId: undefined },
  ],
  [
    "ignores a legacy goal beside a product",
    "?goalId=proj_old&projectId=proj_1&productId=prod_1",
    { projectId: "proj_1", productId: "prod_1" },
  ],
]);

describeSearch("/chat", [
  [
    "has no selection by default",
    "",
    {
      session: undefined,
      agentId: undefined,
      productId: undefined,
      projectId: undefined,
      ticketId: undefined,
      bucket: undefined,
      question: undefined,
      mode: undefined,
    },
  ],
  [
    "reads a linked chat and its filters",
    "?session=chat_1&agentId=agent_1&productId=prod_1&projectId=proj_1&ticketId=tkt_1&bucket=attention&question=q_1",
    {
      session: "chat_1",
      agentId: "agent_1",
      productId: "prod_1",
      projectId: "proj_1",
      ticketId: "tkt_1",
      bucket: "attention",
      question: "q_1",
    },
  ],
  ["reads the all bucket", "?bucket=all", { bucket: "all" }],
  ["reads the pinned bucket", "?bucket=pinned", { bucket: "pinned" }],
  ["reads the active bucket", "?bucket=active", { bucket: "active" }],
  ["reads the snoozed bucket", "?bucket=snoozed", { bucket: "snoozed" }],
  ["reads the archived bucket", "?bucket=archived", { bucket: "archived" }],
  ["drops an unknown bucket", "?bucket=starred", { bucket: undefined }],
  ["reads the group chat mode", "?mode=groups", { mode: "groups" }],
  ["leaves the default mode out", "?mode=direct", { mode: undefined }],
  ["drops an unknown mode", "?mode=rooms", { mode: undefined }],
  [
    "prefers a linked direct chat to the group chat mode",
    "?mode=groups&session=chat_1",
    { mode: undefined, session: "chat_1" },
  ],
]);

describeSearch("/comms", [
  [
    "has no selection by default",
    "",
    { room: undefined, status: undefined, question: undefined },
  ],
  [
    "reads a linked room",
    "?room=room_1&status=active&question=q_1",
    { room: "room_1", status: "active", question: "q_1" },
  ],
  ["reads the all status", "?status=all", { status: "all" }],
  ["reads the needs-input status", "?status=needs_input", { status: "needs_input" }],
  ["reads the closed status", "?status=closed", { status: "closed" }],
  ["reads legacy paused rooms", "?status=paused", { status: "needs_input" }],
  [
    "reads legacy rooms awaiting the owner",
    "?status=needs_owner_input",
    { status: "needs_input" },
  ],
  ["drops an unknown status", "?status=archived", { status: undefined }],
]);

describeSearch("/inbox", [
  ["has no card by default", "", { card: undefined }],
  ["reads a linked card", "?card=card_1", { card: "card_1" }],
  ["drops a blank card", "?card=%20", { card: undefined }],
]);

describeSearch("/agents", [
  ["has no agent by default", "", { agentId: undefined, configure: undefined }],
  ["reads an agent", "?agentId=agent_1", { agentId: "agent_1" }],
  ["reads an agent to configure", "?configure=agent_1", { configure: "agent_1" }],
  [
    "drops blank agents",
    "?agentId=&configure=%20",
    { agentId: undefined, configure: undefined },
  ],
]);

describeSearch("/projects", [
  ["has no product by default", "", { productId: undefined }],
  ["reads a product filter", "?productId=prod_1", { productId: "prod_1" }],
  ["drops a blank product", "?productId=%20", { productId: undefined }],
]);

describeSearch("/settings", [
  ["has no tab by default", "", { tab: undefined }],
  ["reads the general tab", "?tab=general", { tab: "general" }],
  ["reads the hosts tab", "?tab=hosts", { tab: "hosts" }],
  ["reads the models tab", "?tab=models", { tab: "models" }],
  ["reads the linear tab", "?tab=linear", { tab: "linear" }],
  ["reads the system tab", "?tab=system", { tab: "system" }],
  ["reads the legacy providers tab as hosts", "?tab=providers", { tab: "hosts" }],
  ["drops an unknown tab", "?tab=billing", { tab: undefined }],
]);

describe("redirects", () => {
  it.each([
    ["/", "/board"],
    ["/goals", "/projects"],
    ["/schedules", "/routines"],
  ])("opens %s at %s", async (from, to) => {
    expect((await open(from)).pathname).toBe(to);
  });

  it.each(["/dashboard", "/routines", "/products"])(
    "opens %s, which takes no settings",
    async (path) => {
      expect(await open(path)).toEqual({ pathname: path, search: {} });
    },
  );
});
