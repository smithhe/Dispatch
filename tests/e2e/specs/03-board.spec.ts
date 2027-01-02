import { expect, test } from "../fixtures/index.ts";
import { TICKETS } from "../fixtures/seed.ts";

const STAGE_PATH = /^\/api\/v1\/tickets\/[^/]+\/stage$/;

const BLOCKER = {
  reason: "Waiting on the design review",
  owner: "design",
  nextAction: "Ping the reviewer on Monday",
};

test("shows each seeded ticket once, in its stage", async ({ board }) => {
  await board.goto();
  await board.expectInColumn(TICKETS.ready.title, "Ready");
  await board.expectInColumn(TICKETS.inProgress.title, "In Progress");
  await board.expectInColumn(TICKETS.inReview.title, "In Review");
  await expect(board.cards).toHaveCount(3);
});

test.describe("moving a ticket persists", () => {
  test("with the stage menu", async ({ page, board }) => {
    await board.move(TICKETS.ready.title, "In Progress");
    await board.expectInColumn(TICKETS.ready.title, "In Progress");
    await page.reload();
    await board.expectInColumn(TICKETS.ready.title, "In Progress");
  });

  test("by drag and drop", async ({ page, board }) => {
    await board.drag(TICKETS.inProgress.title, "In Review");
    await board.expectInColumn(TICKETS.inProgress.title, "In Review");
    await page.reload();
    await board.expectInColumn(TICKETS.inProgress.title, "In Review");
  });
});

test.describe("blocking", () => {
  test("needs a reason, an owner, and a next action", async ({
    page,
    board,
  }) => {
    const alert = board.blockDialog.getByRole("alert");
    const missing: Partial<typeof BLOCKER>[] = [
      { ...BLOCKER, reason: " " },
      { ...BLOCKER, owner: " " },
      { ...BLOCKER, nextAction: " " },
    ];
    for (const fields of missing) {
      // The dialog keeps its alert until it is closed, so each field gets a dialog of its own.
      await board.move(TICKETS.ready.title, "Blocked");
      await expect(board.blockDialog).toBeVisible();
      await expect(alert).toBeHidden();
      await board.fillBlocker(fields);
      await board.confirmBlock();
      await expect(alert).toBeVisible();
      await board.blockDialog.getByRole("button", { name: "Cancel" }).click();
      await expect(board.blockDialog).toBeHidden();
    }

    await board.move(TICKETS.ready.title, "Blocked");
    await board.fillBlocker(BLOCKER);
    await board.confirmBlock();
    await expect(board.blockDialog).toBeHidden();

    for (const reload of [false, true]) {
      if (reload) await page.reload();
      await board.expectInColumn(TICKETS.ready.title, "Blocked");
      const card = board.card(TICKETS.ready.title);
      await expect(card).toContainText(BLOCKER.reason);
      await expect(card).toContainText(BLOCKER.owner);
      await expect(card).toContainText(BLOCKER.nextAction);
    }
  });

  test("can be cancelled, leaving the card in place", async ({
    page,
    board,
  }) => {
    for (const open of [
      () => board.move(TICKETS.ready.title, "Blocked"),
      () => board.drag(TICKETS.ready.title, "Blocked"),
    ]) {
      await open();
      await board.fillBlocker(BLOCKER);
      await board.blockDialog.getByRole("button", { name: "Cancel" }).click();
      await expect(board.blockDialog).toBeHidden();
      await board.expectInColumn(TICKETS.ready.title, "Ready");
    }
    await page.reload();
    await board.expectInColumn(TICKETS.ready.title, "Ready");
  });

  test("Unblock restores the stage the ticket came from", async ({
    page,
    board,
  }) => {
    await board.move(TICKETS.inReview.title, "Blocked");
    await board.fillBlocker(BLOCKER);
    await board.confirmBlock();
    await board.expectInColumn(TICKETS.inReview.title, "Blocked");
    await page.reload();

    const card = board.card(TICKETS.inReview.title);
    await expect(card).toContainText("Prior: In Review");
    await card.getByRole("button", { name: "Unblock" }).click();
    await board.expectInColumn(TICKETS.inReview.title, "In Review");
    await expect(card).not.toContainText(BLOCKER.reason);
    await page.reload();
    await board.expectInColumn(TICKETS.inReview.title, "In Review");
  });
});

test.describe("completing", () => {
  test("needs the verification confirmation, then is final", async ({
    page,
    board,
    ticket,
    api,
  }) => {
    const { id, title } = TICKETS.inReview;
    await board.move(title, "Done");
    const dialog = board.completeDialog;
    const markDone = dialog.getByRole("button", { name: "Mark Done" });
    const verified = dialog.getByRole("checkbox", {
      name: "Verification checks completed",
    });

    await expect(verified).not.toBeChecked();
    await expect(markDone).toBeDisabled();
    // The server does not take the page's word for it either.
    const unverified = await api.mutate("POST", `/api/v1/tickets/${id}/stage`, {
      data: { target_stage: "done", verified: false },
    });
    expect(unverified.status()).toBe(409);
    await board.expectInColumn(title, "In Review");

    await verified.check();
    await markDone.click();
    await expect(dialog).toBeHidden();

    await board.goto("?includeCompleted=true");
    await board.expectInColumn(title, "Done");
    await expect(board.stageSelect(title)).toBeDisabled();
    // Dropping the card elsewhere sends nothing. The server would refuse the move, and the card
    // would then end up in the same place.
    const moves: string[] = [];
    page.on("request", (request) => {
      const { pathname } = new URL(request.url());
      if (request.method() === "POST" && STAGE_PATH.test(pathname)) {
        moves.push(pathname);
      }
    });
    await board.drag(title, "Ready");
    await board.expectInColumn(title, "Done");
    await page.reload();
    await board.expectInColumn(title, "Done");
    expect(moves).toEqual([]);

    await ticket.goto(id);
    await expect(ticket.stage).toBeDisabled();

    const reopen = await api.mutate("POST", `/api/v1/tickets/${id}/stage`, {
      data: { target_stage: "ready" },
    });
    expect(reopen.status()).toBe(409);
    await board.goto("?includeCompleted=true");
    await board.expectInColumn(title, "Done");
  });

  test("a code ticket without a merged pull request is refused", async ({
    page,
    board,
    guard,
  }) => {
    const { title } = TICKETS.inProgress;
    // Before In Review the server refuses any code ticket, merged or not.
    await board.move(title, "In Review");
    await board.expectInColumn(title, "In Review");

    guard.expectHttpError(409, "POST", STAGE_PATH);
    await board.move(title, "Done");
    const dialog = board.completeDialog;
    await expect(dialog).toBeVisible();
    const markDone = dialog.getByRole("button", { name: "Mark Done" });
    // Everything the owner can confirm is confirmed. Only the server knows nothing was merged.
    for (const name of [
      "Verification checks completed",
      "Pull request merged with unlocked review gate",
    ]) {
      await expect(markDone).toBeDisabled();
      await dialog.getByRole("checkbox", { name }).check();
    }
    await markDone.click();
    await expect(dialog.getByRole("alert")).toHaveText(
      "code ticket requires an approved pull request review gate before completion",
    );
    await dialog.getByRole("button", { name: "Cancel" }).click();
    await board.expectInColumn(title, "In Review");
    await page.reload();
    await board.expectInColumn(title, "In Review");
  });
});

test.describe("filters live in the URL", () => {
  test("and survive a reload and a trip through a ticket and Back", async ({
    page,
    board,
    ticket,
  }) => {
    await board.filter("project").selectOption({ label: "Core Runtime" });
    await expect(board.cards).toHaveCount(2);
    await board.textFilter.fill("audit");
    await expect(board.cards).toHaveCount(1);
    await expect(page).toHaveURL(/[?&]projectId=proj_core/);
    await expect(page).toHaveURL(/[?&]q=audit/);

    const expectFiltered = async () => {
      await expect(board.textFilter).toHaveValue("audit");
      await expect(board.filter("project")).toHaveValue("proj_core");
      await expect(board.card(TICKETS.inProgress.title)).toBeVisible();
      await expect(board.cards).toHaveCount(1);
    };
    await page.reload();
    await expectFiltered();

    await board.openTicket(TICKETS.inProgress.title);
    await expect(ticket.title).toHaveValue(TICKETS.inProgress.title);
    await page.goBack();
    await expect(ticket.pane).toBeHidden();
    await expectFiltered();
  });

  test("Clear Filters empties them and Back brings them back", async ({
    page,
    board,
  }) => {
    await board.goto("?stage=in_review&kind=non_code");
    await expect(board.cards).toHaveCount(1);
    await page.getByRole("button", { name: "Clear Filters" }).click();
    await expect(board.cards).toHaveCount(3);

    await page.goBack();
    await expect(board.filter("stage")).toHaveValue("in_review");
    await expect(board.filter("ticket kind")).toHaveValue("non_code");
    await expect(board.cards).toHaveCount(1);
  });

  test("narrow the board by agent and by product", async ({ board }) => {
    await board.filter("agent").selectOption("agent_cursor");
    await expect(board.cards).toHaveCount(1);
    await expect(board.card(TICKETS.inReview.title)).toBeVisible();
    await board.goto("?productId=prod_mobile");
    await expect(board.cards).toHaveCount(0);
  });
});
