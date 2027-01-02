import { expect, test } from "../fixtures/index.ts";
import { SEED_CARD, TICKETS } from "../fixtures/seed.ts";
import { AGENTS } from "../pages/chat.ts";
import { InboxPage } from "../pages/inbox.ts";

const RESOLVE_PATH = /^\/api\/v1\/inbox\/[^/]+\/resolve$/;
const { title } = SEED_CARD;

/** The card left Pending, sits in Resolved, and shows its outcome, also after a reload. */
async function expectResolved(
  inbox: InboxPage,
  outcome: string,
  detail?: string,
): Promise<void> {
  for (const reload of [false, true]) {
    if (reload) await inbox.goto();
    await inbox.expectCounts(0, 1);
    await expect(inbox.queueItem(title)).toBeHidden();
  }
  await inbox.tab("Resolved").click();
  const card = await inbox.select(title);
  const summary = card.getByLabel("Resolution summary");
  await expect(summary).toContainText(outcome);
  if (detail !== undefined) await expect(summary).toContainText(detail);
  await expect(inbox.decisionButtons(title)).toHaveCount(0);
}

test("Accept resolves the card with its note", async ({ inbox }) => {
  await inbox.goto();
  await inbox.expectCounts(1, 0);
  await inbox.accept(title, "Fifteen is plenty");
  await expect(inbox.notice).toContainText("Decision recorded (Accepted)");
  await expectResolved(inbox, "Accepted", "Fifteen is plenty");
});

test("Choose alternative resolves the card with the chosen option", async ({
  inbox,
  ticket,
}) => {
  await inbox.goto();
  await inbox.chooseAlternative(title, "Cap at 30s");
  await expect(inbox.notice).toContainText("Decision recorded");
  await expectResolved(inbox, "Alternative Chosen", "Cap at 30s");

  await ticket.goto(TICKETS.inProgress.id);
  await ticket.openTab("Questions");
  await expect(ticket.pane.getByText("Answer: Cap at 30s")).toBeVisible();
});

test("Request changes resolves the card with the requested change", async ({
  inbox,
}) => {
  await inbox.goto();
  await inbox.requestChanges(title, "Add jitter first");
  await expect(inbox.notice).toContainText("Decision recorded");
  await expectResolved(inbox, "Changes Requested", "Add jitter first");
});

test("asking a question keeps the card pending and records the exchange", async ({
  page,
  inbox,
}) => {
  await inbox.goto();
  await inbox.askQuestion(title, "What does the proxy allow?");
  await expect(inbox.notice).toContainText("card remains pending");
  for (const reload of [false, true]) {
    if (reload) await page.reload();
    await inbox.expectCounts(1, 0);
    await expect(inbox.card(title)).toContainText("What does the proxy allow?");
  }
  await inbox.accept(title);
  await expectResolved(inbox, "Accepted");
});

test("a question already asked by a worker is queued, and answering it updates the ticket", async ({
  control,
  inbox,
  ticket,
}) => {
  const asked = await control.createWorkerQuestion({
    title: "Pick a log format",
    question: "Should the audit log be JSON or plain text?",
    options: ["JSON", "Plain text"],
    ticketId: TICKETS.ready.id,
    agentId: "agent_codex",
  });
  await inbox.goto();
  await inbox.expectCounts(2, 0);
  await expect(inbox.queueItem("Pick a log format")).toBeVisible();

  await inbox.goto(asked.decision_card_id);
  await expect(inbox.card("Pick a log format")).toContainText(
    "Should the audit log be JSON or plain text?",
  );
  await inbox.chooseAlternative("Pick a log format", "JSON");
  await inbox.expectCounts(1, 1);

  await ticket.goto(TICKETS.ready.id);
  await ticket.openTab("Questions");
  await expect(ticket.pane.getByText("Answer: JSON")).toBeVisible();
});

test("an approval requested while the Inbox is open shows up by itself", async ({
  page,
  api,
  inbox,
}) => {
  const { id, name } = AGENTS.codex;
  const created = await api.mutate("POST", "/api/v1/comms/rooms", {
    data: {
      title: "Release room",
      product_id: "prod_dispatch",
      participant_agent_ids: [id],
    },
  });
  expect(created.ok(), await created.text()).toBe(true);
  const { room } = (await created.json()) as { room: { id: string } };

  // The stream opens with the state of the room, so its response means the page is subscribed.
  const subscribed = page.waitForResponse(/\/api\/v1\/comms\/events\/stream/);
  await inbox.goto();
  await inbox.expectCounts(1, 0);
  await subscribed;

  const posted = await api.mutate(
    "POST",
    `/api/v1/comms/rooms/${room.id}/messages`,
    {
      data: {
        content: `@${name} [[e2e:approval action="cargo test"]]`,
        mentioned_agent_ids: [id],
      },
    },
  );
  expect(posted.ok(), await posted.text()).toBe(true);
  // Nothing from here on navigates or refreshes the page.
  const approval = "Room Approval Request: Release room";
  await expect(inbox.queueItem(approval)).toBeVisible();
  await inbox.expectCounts(2, 0);

  await inbox.select(approval);
  await inbox.accept(approval);
  await inbox.expectCounts(1, 1);
  await expect(inbox.queueItem(approval)).toBeHidden();
});

test("a deep link to a resolved card opens it read-only", async ({ inbox }) => {
  await inbox.goto();
  await inbox.accept(title, "Agreed");
  await expect(inbox.notice).toBeVisible();

  await inbox.goto(SEED_CARD.id);
  const card = inbox.card(title);
  await expect(card.getByLabel("Resolution summary")).toContainText("Accepted");
  await expect(card).toContainText("Agreed");
  await expect(inbox.decisionButtons(title)).toHaveCount(0);
});

test.describe("resolving a card twice", () => {
  test("from a stale tab is refused and keeps the first decision", async ({
    context,
    inbox,
    guard,
  }) => {
    guard.expectHttpError(409, "POST", RESOLVE_PATH);
    await inbox.goto();
    const staleTab = new InboxPage(await context.newPage());
    await staleTab.goto();
    await expect(staleTab.card(title)).toBeVisible();

    await inbox.accept(title, "First decision");
    await expect(inbox.notice).toContainText("Decision recorded (Accepted)");

    await staleTab.chooseAlternative(title, "Cap at 30s");
    await expect(staleTab.page.getByRole("alert")).toBeVisible();
    await staleTab.goto(SEED_CARD.id);
    const summary = staleTab.card(title).getByLabel("Resolution summary");
    await expect(summary).toContainText("Accepted");
    await expect(summary).toContainText("First decision");
    await expect(summary).not.toContainText("Cap at 30s");
  });

  test("at the same moment lets exactly one decision win", async ({
    api,
    inbox,
  }) => {
    const notes = ["one", "two", "three", "four", "five"];
    const responses = await Promise.all(
      notes.map((note) =>
        api.mutate("POST", `/api/v1/inbox/${SEED_CARD.id}/resolve`, {
          data: { action: "accept", note: `Decision ${note}` },
        }),
      ),
    );
    const statuses = responses.map((response) => response.status());
    expect([...statuses].sort()).toEqual([200, 409, 409, 409, 409]);

    await inbox.goto(SEED_CARD.id);
    const winner = notes[statuses.indexOf(200)]!;
    await expect(
      inbox.card(title).getByLabel("Resolution summary"),
    ).toContainText(`Decision ${winner}`);
  });
});
