import { expect, test } from "../fixtures/index.ts";
import { TICKETS } from "../fixtures/seed.ts";

test.describe("legacy links", () => {
  for (const [from, to, heading] of [
    ["/", "/board", "Board"],
    ["/goals", "/projects", "Projects"],
    ["/schedules", "/routines", "Routines"],
  ] as const) {
    test(`${from} redirects to ${to}`, async ({ page, shell }) => {
      await page.goto(from);
      await expect(page).toHaveURL(new RegExp(`${to}$`));
      await expect(shell.heading(heading)).toBeVisible();
    });
  }

  test("/board?goalId= becomes a project filter", async ({ page, board }) => {
    await board.goto("?goalId=proj_ui");
    await expect(board.filter("project")).toHaveValue("proj_ui");
    await expect(board.card(TICKETS.inReview.title)).toBeVisible();
    await expect(board.card(TICKETS.ready.title)).toBeHidden();
    await expect(page).toHaveURL(/[?&]projectId=proj_ui/);

    // The old parameter must not pin the filter once the owner changes it.
    await board.filter("project").selectOption({ label: "Core Runtime" });
    await expect(board.card(TICKETS.ready.title)).toBeVisible();
    await expect(board.card(TICKETS.inReview.title)).toBeHidden();
    await page.reload();
    await expect(board.filter("project")).toHaveValue("proj_core");
    await expect(board.card(TICKETS.ready.title)).toBeVisible();
  });

  test("/settings?tab=providers opens the Hosts tab", async ({ settings }) => {
    await settings.goto("providers");
    await expect(settings.tab("Hosts")).toHaveAttribute("aria-selected", "true");
  });
});

test("Quick Add creates a ticket and opens it on the board", async ({
  page,
  shell,
  board,
  ticket,
}) => {
  await page.goto("/projects");
  const dialog = await shell.openQuickAdd();
  await dialog.getByRole("textbox", { name: "Title" }).fill("Ship the changelog");
  await dialog
    .getByRole("combobox", { name: "Project" })
    .selectOption({ label: "Web Workspace" });
  await dialog
    .getByRole("combobox", { name: "Initial Stage" })
    .selectOption({ label: "Ready" });
  await dialog
    .getByRole("combobox", { name: "Assignee (Optional)" })
    .selectOption("agent_cursor");
  await dialog
    .getByRole("textbox", { name: "Description" })
    .fill("Summarize the release.");
  await dialog.getByRole("button", { name: "Create Ticket" }).click();

  await expect(dialog).toBeHidden();
  await expect(page).toHaveURL(/\/board\?ticket=[^&]+$/);
  await expect(ticket.title).toHaveValue("Ship the changelog");
  await expect(ticket.description).toHaveValue("Summarize the release.");
  await expect(ticket.assignee).toHaveValue("agent_cursor");

  await page.reload();
  await expect(ticket.title).toHaveValue("Ship the changelog");
  await ticket.close();
  await board.expectInColumn("Ship the changelog", "Ready");
});

test("Global Search finds and opens a ticket from the keyboard", async ({
  page,
  shell,
  ticket,
}) => {
  await page.goto("/products");
  await expect(shell.heading("Products")).toBeVisible();
  await shell.focusSearch();
  await page.keyboard.type("approval badges");
  const result = shell.searchResults.getByRole("button", {
    name: TICKETS.inProgress.title,
  });
  await expect(result).toBeVisible();
  await page.keyboard.press("Tab");
  await expect(result).toBeFocused();
  await page.keyboard.press("Enter");

  await expect(page).toHaveURL(
    new RegExp(`/board\\?ticket=${TICKETS.inProgress.id}$`),
  );
  await expect(ticket.title).toHaveValue(TICKETS.inProgress.title);
  await expect(shell.searchResults).toBeHidden();
});

test("Global Search says so when nothing matches", async ({ page, shell }) => {
  await shell.focusSearch();
  await page.keyboard.type("zzz-no-such-thing");
  await expect(shell.searchResults).toContainText(
    "No matches for “zzz-no-such-thing”.",
  );
});

test.describe("Escape closes only the topmost layer", () => {
  test("search results, then the ticket pane", async ({
    page,
    shell,
    ticket,
  }) => {
    await ticket.goto(TICKETS.ready.id);
    await shell.focusSearch();
    await page.keyboard.type("audit");
    await expect(shell.searchResults).toBeVisible();

    await page.keyboard.press("Escape");
    await expect(shell.searchResults).toBeHidden();
    await expect(ticket.pane).toBeVisible();

    await page.keyboard.press("Escape");
    await expect(ticket.pane).toBeHidden();
    await expect(page).toHaveURL(/\/board$/);
  });

  test("a stage dialog, then the ticket pane", async ({
    page,
    board,
    ticket,
  }) => {
    await ticket.goto(TICKETS.ready.id);
    await ticket.stage.selectOption({ label: "Blocked" });
    await expect(board.blockDialog).toBeVisible();

    await page.keyboard.press("Escape");
    await expect(board.blockDialog).toBeHidden();
    await expect(ticket.pane).toBeVisible();
    await expect(ticket.stage).toHaveValue("ready");

    await page.keyboard.press("Escape");
    await expect(ticket.pane).toBeHidden();
  });

  test("Quick Add, leaving the board behind it as it was", async ({
    page,
    shell,
    board,
  }) => {
    await board.textFilter.fill("audit");
    await expect(board.cards).toHaveCount(1);
    const dialog = await shell.openQuickAdd();

    await page.keyboard.press("Escape");
    await expect(dialog).toBeHidden();
    await expect(board.textFilter).toHaveValue("audit");
    await expect(board.cards).toHaveCount(1);
  });
});
