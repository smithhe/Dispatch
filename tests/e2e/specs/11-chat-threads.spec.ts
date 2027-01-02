import { expect, test } from "../fixtures/index.ts";
import { TICKETS } from "../fixtures/seed.ts";
import type { NewChat } from "../pages/chat.ts";

const SCOPED: { chat: NewChat; fields: Record<string, string | null> }[] = [
  {
    chat: { agent: "codex", title: "Workspace talk" },
    fields: { scope_kind: "workspace" },
  },
  {
    chat: {
      agent: "antigravity",
      title: "Product talk",
      scope: { kind: "product", label: "Dispatch Mobile" },
    },
    fields: { scope_kind: "product", product_id: "prod_mobile" },
  },
  {
    chat: {
      agent: "cursor",
      title: "Project talk",
      scope: { kind: "project", label: "Web Workspace" },
    },
    fields: { scope_kind: "project", project_id: "proj_ui" },
  },
  {
    chat: {
      agent: "codex",
      title: "Ticket talk",
      scope: { kind: "ticket", label: TICKETS.ready.title },
    },
    fields: { scope_kind: "ticket", ticket_id: TICKETS.ready.id },
  },
];

interface SessionList {
  sessions: ({ title: string } & Record<string, unknown>)[];
}

test("a chat can be opened in every scope, and keeps it", async ({
  page,
  chat,
  api,
}) => {
  for (const { chat: options } of SCOPED) await chat.start(options);
  await page.reload();
  await expect(chat.rows()).toHaveCount(SCOPED.length);

  const { sessions } = await api.get<SessionList>("/api/v1/chat/sessions");
  for (const { chat: options, fields } of SCOPED) {
    await expect(chat.row(options.title)).toBeVisible();
    expect(
      sessions.find(({ title }) => title === options.title),
      options.title,
    ).toMatchObject(fields);
  }
});

test("renaming a thread persists", async ({ page, chat }) => {
  await chat.start({ agent: "codex", title: "Working title" });
  await chat.threadAction("Working title", "Rename");
  const field = chat.hub.getByRole("textbox", {
    name: "Rename thread Working title",
  });
  await field.fill("Final title");
  await chat.hub.getByRole("button", { name: "Save", exact: true }).click();

  for (const reload of [false, true]) {
    if (reload) await page.reload();
    await chat.expectOpen("Final title");
    await expect(chat.row("Final title")).toBeVisible();
    await expect(chat.row("Working title")).toBeHidden();
  }
});

test("pinning a thread persists until it is unpinned", async ({
  page,
  chat,
}) => {
  await chat.start({ agent: "codex", title: "Plain" });
  await chat.start({ agent: "codex", title: "Important" });
  await chat.threadAction("Important", "Pin");
  for (const reload of [false, true]) {
    if (reload) await page.reload();
    await expect(chat.row("Important", chat.threadGroup("Pinned"))).toBeVisible();
    await expect(chat.row("Plain", chat.threadGroup("Active"))).toBeVisible();
    await expect(chat.rows(chat.threadGroup("Pinned"))).toHaveCount(1);
  }

  await chat.threadAction("Important", "Unpin");
  for (const reload of [false, true]) {
    if (reload) await page.reload();
    await expect(chat.rows(chat.threadGroup("Active"))).toHaveCount(2);
    await expect(chat.threadGroup("Pinned")).toBeHidden();
  }
});

test("archiving a thread puts it away, read-only, until it is restored", async ({
  page,
  chat,
}) => {
  await chat.start({ agent: "codex", title: "Keep me" });
  await chat.start({ agent: "codex", title: "Old news" });
  await chat.send("Remember this");
  await expect(chat.replyText("ACK: Remember this")).toHaveCount(1);
  await chat.threadAction("Old news", "Archive");

  for (const reload of [false, true]) {
    if (reload) await page.goto("/chat");
    await expect(chat.archived).toBeVisible();
    await expect(chat.rows(chat.threadGroup("Active"))).toHaveCount(1);
    await expect(chat.row("Keep me")).toBeVisible();
  }

  await chat.archived.getByRole("button", { name: /^Archived/ }).click();
  await chat.thread("Old news").click();
  await expect(chat.replyText("ACK: Remember this")).toHaveCount(1);
  await expect(chat.composer).toBeDisabled();

  await chat.button("Restore").click();
  await expect(chat.composer).toBeEnabled();
  await chat.reload();
  await expect(chat.composer).toBeEnabled();
  await expect(chat.rows(chat.threadGroup("Active"))).toHaveCount(2);
  await expect(chat.archived).toBeHidden();
});

test("filters by agent and bucket live in the URL and survive a reload", async ({
  page,
  chat,
}) => {
  await chat.start({ agent: "codex", title: "Codex pinned", pinned: true });
  await chat.start({ agent: "codex", title: "Codex plain" });
  await chat.start({ agent: "cursor", title: "Cursor pinned", pinned: true });
  await expect(chat.rows()).toHaveCount(3);

  const filters = await chat.openFilters();
  await filters
    .getByRole("combobox", { name: "Filter by Agent" })
    .selectOption("agent_codex");
  await expect(chat.rows()).toHaveCount(2);
  await filters.getByRole("tab", { name: /^Pinned/ }).click();
  await expect(chat.rows()).toHaveCount(1);
  await expect(page).toHaveURL(/[?&]agentId=agent_codex/);
  await expect(page).toHaveURL(/[?&]bucket=pinned/);

  await page.reload();
  await expect(chat.row("Codex pinned")).toBeVisible();
  await expect(chat.rows()).toHaveCount(1);
});

test("searching narrows the threads by title", async ({ chat }) => {
  await chat.start({ agent: "codex", title: "Release notes" });
  await chat.start({ agent: "cursor", title: "Login page" });
  const search = chat.hub.getByRole("searchbox", { name: "Search threads" });
  await search.fill("login");
  await expect(chat.rows()).toHaveCount(1);
  await expect(chat.row("Login page")).toBeVisible();
  await search.fill("");
  await expect(chat.rows()).toHaveCount(2);
});

test("an unsent draft stays with its own thread", async ({ chat }) => {
  await chat.start({ agent: "codex", title: "First thread" });
  await chat.start({ agent: "codex", title: "Second thread" });
  await chat.composer.fill("Half a thought");

  await chat.thread("First thread").click();
  await chat.expectOpen("First thread");
  await expect(chat.composer).toHaveValue("");

  await chat.thread("Second thread").click();
  await chat.expectOpen("Second thread");
  await expect(chat.composer).toHaveValue("Half a thought");
});
