import { expect, test } from "../fixtures/index.ts";
import type { ChatPage } from "../pages/chat.ts";
import type { InboxPage } from "../pages/inbox.ts";

const ACTION = '[[e2e:approval action="cargo test"]]';

/** Opens a product-scoped chat with an approval waiting, and returns its inbox title. */
async function requestApproval(chat: ChatPage, title: string): Promise<string> {
  await chat.start({
    agent: "codex",
    title,
    scope: { kind: "product", label: "Dispatch Platform" },
  });
  await chat.send(ACTION);
  await expect(chat.approval).toBeVisible();
  return `Chat Approval Request: ${title}`;
}

/** The chat shows `reply` and no open approval, and the inbox has nothing pending for it. */
async function expectSettled(
  chat: ChatPage,
  inbox: InboxPage,
  chatTitle: string,
  reply: string,
): Promise<void> {
  if (new URL(chat.page.url()).pathname !== "/chat") {
    await chat.goto();
    await chat.thread(chatTitle).first().click();
  }
  for (const reload of [false, true]) {
    if (reload) await chat.reload();
    await expect(chat.replyText(reply)).toHaveCount(1);
    await expect(
      chat.approval.getByRole("button", { name: "Approve" }),
    ).toBeHidden();
    await chat.expectIdle();
  }
  await inbox.goto();
  await inbox.expectCounts(1, 1);
  await expect(
    inbox.queueItem(`Chat Approval Request: ${chatTitle}`),
  ).toBeHidden();
}

test.describe("an approval in a product chat", () => {
  test("waits in the chat and the inbox; approving in the chat clears both", async ({
    page,
    chat,
    inbox,
  }) => {
    const card = await requestApproval(chat, "Release check");
    const chatUrl = page.url();
    await inbox.goto();
    await inbox.expectCounts(2, 0);
    await expect(inbox.queueItem(card)).toBeVisible();

    await page.goto(chatUrl);
    await chat.approval.getByRole("button", { name: "Approve" }).click();
    await expectSettled(chat, inbox, "Release check", "APPROVED:answered");
  });

  test("resumes the chat when accepted from the inbox", async ({
    chat,
    inbox,
    control,
  }) => {
    const card = await requestApproval(chat, "Inbox approval");
    await inbox.goto();
    await inbox.select(card);
    await inbox.accept(card);
    await expect(inbox.notice).toBeVisible();
    await expectSettled(chat, inbox, "Inbox approval", "APPROVED:answered");
    expect(await control.getHarnessCalls()).toHaveLength(1);
  });

  test("passes the note on when rejected in the chat", async ({
    chat,
    inbox,
  }) => {
    await requestApproval(chat, "Rejected in chat");
    await chat.approval
      .getByRole("textbox", { name: /^Approval note for / })
      .fill("Use the staging branch");
    await chat.approval.getByRole("button", { name: "Reject" }).click();
    await expectSettled(
      chat,
      inbox,
      "Rejected in chat",
      "REJECTED:Use the staging branch",
    );
  });

  test("passes the note on when changes are requested from the inbox", async ({
    chat,
    inbox,
  }) => {
    const card = await requestApproval(chat, "Rejected in inbox");
    await inbox.goto();
    await inbox.select(card);
    await inbox.requestChanges(card, "Run the linter first");
    await expect(inbox.notice).toBeVisible();
    await expectSettled(
      chat,
      inbox,
      "Rejected in inbox",
      "REJECTED:Run the linter first",
    );
  });

  test("is still waiting after a reload", async ({ chat, inbox }) => {
    await requestApproval(chat, "Patient approval");
    await chat.reload();
    await expect(chat.approval).toHaveCount(1);
    await expect(chat.button("Stop")).toBeVisible();
    await chat.approval.getByRole("button", { name: "Approve" }).click();
    await expectSettled(chat, inbox, "Patient approval", "APPROVED:answered");
  });
});

test("a question the agent asks is answered in the chat, and the answer starts its next turn", async ({
  chat,
  control,
}) => {
  const title = "Which log format?";
  const card = chat.question(title);
  const submit = card.getByRole("button", { name: "Submit answer" });
  await chat.start({ agent: "codex", title: "Needs an answer" });
  await chat.send(`[[e2e:question text="${title}"]]`);
  for (const reload of [false, true]) {
    if (reload) await chat.reload();
    await expect(card).toContainText("Needs your answer");
    await expect(submit).toBeDisabled();
    await chat.expectIdle();
  }
  expect(await control.getHarnessCalls()).toHaveLength(1);

  await card.getByRole("radio", { name: "Option B", exact: true }).check();
  await submit.click();
  for (const reload of [false, true]) {
    if (reload) await chat.reload();
    await expect(card).toContainText("Answered");
    await expect(
      card.getByRole("list", { name: "Selected answers" }),
    ).toHaveText("Option B");
    await expect(submit).toBeHidden();
    await expect(chat.ownerMessages).toHaveCount(2);
    await expect(chat.agentMessages).toHaveCount(2);
    for (const message of [chat.ownerMessages.last(), chat.lastReply]) {
      await expect(message).toContainText(`Owner answered: ${title}`);
      await expect(message).toContainText("Option B");
    }
    await chat.expectIdle();
  }
  const calls = await control.getHarnessCalls();
  expect(calls, "the answer is delivered once").toHaveLength(2);
  expect(calls[1]!.prompt_snippet).toContain("Option B");
});

test("an approval in a workspace chat never reaches the inbox", async ({
  page,
  chat,
  inbox,
}) => {
  await chat.start({ agent: "codex", title: "Private approval" });
  await chat.send(ACTION);
  await expect(chat.approval).toBeVisible();
  const chatUrl = page.url();

  await inbox.goto();
  await inbox.expectCounts(1, 0);
  await expect(inbox.queueItem("Private approval")).toBeHidden();

  await page.goto(chatUrl);
  await chat.approval.getByRole("button", { name: "Approve" }).click();
  await expect(chat.replyText("APPROVED:approved")).toHaveCount(1);
  await chat.expectIdle();
});
