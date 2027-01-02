import { expect, test } from "../fixtures/index.ts";
import { SEED_CARD, TICKETS } from "../fixtures/seed.ts";

test("edits to title, description, and assignee persist", async ({
  page,
  board,
  ticket,
}) => {
  await ticket.goto(TICKETS.ready.id);
  await ticket.title.fill("Show a retry countdown");
  await ticket.description.fill("Count down to the next attempt.");
  await ticket.assignee.selectOption("agent_cursor");
  await ticket.save();

  await page.reload();
  await expect(ticket.title).toHaveValue("Show a retry countdown");
  await expect(ticket.description).toHaveValue("Count down to the next attempt.");
  await expect(ticket.assignee).toHaveValue("agent_cursor");

  await ticket.close();
  await expect(board.card("Show a retry countdown")).toContainText(
    "Cursor Specialist",
  );
  await expect(board.card(TICKETS.ready.title)).toBeHidden();
});

test("the assignee can be cleared", async ({ page, ticket }) => {
  await ticket.goto(TICKETS.ready.id);
  await ticket.assignee.selectOption({ label: "Unassigned" });
  await ticket.save();
  await page.reload();
  await expect(ticket.title).toHaveValue(TICKETS.ready.title);
  await expect(ticket.assignee).toHaveValue("");
});

test("halting and resuming a ticket persists", async ({ page, ticket }) => {
  await ticket.goto(TICKETS.ready.id);
  await ticket.pane.getByRole("button", { name: "Halt Ticket" }).click();
  const dialog = page.getByRole("dialog", { name: /^Halt Ticket/ });
  await dialog.getByLabel("Halt Reason").fill("Scope changed");
  await dialog.getByRole("button", { name: "Confirm Halt Ticket" }).click();
  await expect(dialog).toBeHidden();

  const resume = ticket.pane.getByRole("button", { name: "Resume Ticket" });
  await expect(resume).toBeVisible();
  await page.reload();
  await resume.click();
  await expect(
    ticket.pane.getByRole("button", { name: "Halt Ticket" }),
  ).toBeVisible();
  await page.reload();
  await expect(
    ticket.pane.getByRole("button", { name: "Halt Ticket" }),
  ).toBeVisible();
});

test.describe("answering a question on the ticket", () => {
  test("clears it from the ticket, the inbox, and the dashboard", async ({
    page,
    shell,
    board,
    ticket,
    inbox,
  }) => {
    const { question, title } = SEED_CARD;
    await expect(board.card(TICKETS.inProgress.title)).toContainText("1Q");

    await ticket.goto(TICKETS.inProgress.id);
    await ticket.openTab("Questions");
    await ticket.answerWithOption(question, "Cap at 30s");
    await expect(ticket.pane.getByText("Answer: Cap at 30s")).toBeVisible();
    await expect(ticket.answerOptions(question)).toBeHidden();

    await page.reload();
    await ticket.openTab("Questions");
    await expect(ticket.pane.getByText("Answer: Cap at 30s")).toBeVisible();
    await expect(ticket.answerOptions(question)).toBeHidden();
    await ticket.close();
    await expect(board.card(TICKETS.inProgress.title)).toBeVisible();
    await expect(board.card(TICKETS.inProgress.title)).not.toContainText("1Q");

    await inbox.goto();
    await inbox.expectCounts(0, 1);
    await inbox.tab("Resolved").click();
    await expect(await inbox.select(title)).toContainText("Cap at 30s");

    await page.goto("/dashboard");
    await expect(
      page.getByRole("button", { name: /^Needs Attention 0/ }),
    ).toBeVisible();
    await expect(shell.navLink("Inbox")).toHaveAccessibleName("Inbox");
  });

  test("accepts a custom answer", async ({ ticket, inbox }) => {
    const { question, title } = SEED_CARD;
    await ticket.goto(TICKETS.inProgress.id);
    await ticket.openTab("Questions");
    await ticket.answerWithText(question, "Cap at 20s with jitter");
    await expect(ticket.answerOptions(question)).toBeHidden();
    await expect(ticket.pane.getByText("Answer: Cap at 20s with jitter")).toBeVisible();

    await inbox.goto(SEED_CARD.id);
    await expect(inbox.card(title)).toContainText("Cap at 20s with jitter");
    await expect(inbox.decisionButtons(title)).toHaveCount(0);
  });
});
