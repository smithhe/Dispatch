import type { ChatPage } from "../pages/chat.ts";
import { expect, test } from "../fixtures/index.ts";

/** Asks the agent which provider session it is in, and whether it was given a summary. */
async function readHandle(chat: ChatPage) {
  const replies = await chat.agentMessages.count();
  await chat.send("[[e2e:handle]]");
  await expect(chat.agentMessages).toHaveCount(replies + 1);
  const pattern = /HANDLE:(\S+) \((REUSED|FRESH)\) SUMMARY:(yes|no)/;
  await expect(chat.lastReply).toContainText(pattern);
  await chat.expectIdle();
  const match = pattern.exec(await chat.lastReply.innerText())!;
  return { id: match[1], use: match[2], summary: match[3] };
}

async function sendCompactCommand(chat: ChatPage): Promise<void> {
  await chat.composer.fill("/compact");
  await chat.button("Send").click();
}

const usage = (chat: ChatPage, text: string) =>
  chat.panel.getByText(text, { exact: true });

test("Codex compacts natively: usage drops and its session goes on", async ({
  chat,
  control,
}) => {
  await chat.start({ agent: "codex", title: "Native compaction" });
  const before = await readHandle(chat);
  await chat.send("[[e2e:usage used=150000 max=200000]]");
  await expect(usage(chat, "75% · 150k / 200k")).toBeVisible();

  await sendCompactCommand(chat);
  for (const reload of [false, true]) {
    if (reload) await chat.reload();
    await expect(usage(chat, "1% · 1k / 200k")).toBeVisible();
    await chat.expectIdle();
  }
  // The command is an action, not a message.
  await expect(chat.ownerMessages).toHaveCount(2);

  // Whether a summary also travels along is the server's business: it keeps one as a fallback.
  expect(await readHandle(chat)).toMatchObject({ id: before.id, use: "REUSED" });
  const outcomes = (await control.getHarnessCalls()).map(
    ({ compact_outcome }) => compact_outcome ?? "turn",
  );
  expect(outcomes).toEqual(["turn", "turn", "ok", "turn"]);
});

test("Antigravity has no native compaction: it continues in a new session from a summary", async ({
  chat,
  control,
}) => {
  await chat.start({ agent: "antigravity", title: "Fallback compaction" });
  const before = await readHandle(chat);
  await chat.button("Compact").click();
  await expect(chat.panel.getByText(/^Context compacted/)).toBeVisible();

  await chat.reload();
  const after = await readHandle(chat);
  expect(after).toMatchObject({ use: "FRESH", summary: "yes" });
  expect(after.id).not.toBe(before.id);
  const outcomes = (await control.getHarnessCalls()).map(
    ({ compact_outcome }) => compact_outcome,
  );
  expect(
    outcomes.filter(Boolean),
    "the harness is never asked to compact",
  ).toEqual([]);
});

test("Codex falls back to a summary when its session has expired", async ({
  chat,
  control,
}) => {
  await chat.start({ agent: "codex", title: "Expired compaction" });
  const before = await readHandle(chat);
  await control.setCompactMode("expired");
  await sendCompactCommand(chat);
  await expect(chat.panel.getByText(/^Context compacted/)).toBeVisible();

  await chat.reload();
  const after = await readHandle(chat);
  expect(after).toMatchObject({ use: "FRESH", summary: "yes" });
  expect(after.id).not.toBe(before.id);
  const outcomes = (await control.getHarnessCalls()).map(
    ({ compact_outcome }) => compact_outcome,
  );
  expect(
    outcomes.filter(Boolean),
    "native compaction is tried once, then given up on",
  ).toEqual(["expired"]);
});

test("a failed compaction says so, keeps the session, and can be retried", async ({
  chat,
  control,
  guard,
}) => {
  await chat.start({ agent: "codex", title: "Unavailable compaction" });
  const before = await readHandle(chat);
  await chat.send("[[e2e:usage used=150000 max=200000]]");
  await expect(usage(chat, "75% · 150k / 200k")).toBeVisible();

  guard.expectHttpError(503, "POST", /\/compact$/);
  await control.setCompactMode("unavailable");
  await chat.button("Compact").click();
  await expect(chat.alert).toContainText("temporarily unavailable");
  await expect(usage(chat, "75% · 150k / 200k")).toBeVisible();
  expect(await readHandle(chat)).toEqual({
    id: before.id,
    use: "REUSED",
    summary: "no",
  });

  await control.setCompactMode("ok");
  await chat.alert.getByRole("button", { name: "Retry" }).click();
  await expect(usage(chat, "1% · 1k / 200k")).toBeVisible();
  await expect(chat.alert).toBeHidden();
  await chat.reload();
  expect((await readHandle(chat)).id).toBe(before.id);
});

test("/compact is refused while a turn is running", async ({
  chat,
  control,
}) => {
  await chat.start({ agent: "codex", title: "Busy" });
  await chat.send("[[e2e:hold gate=work]]");
  await control.waitGate("work");

  await expect(chat.button("Compact")).toBeDisabled();
  await chat.composer.fill("/compact");
  await chat.button(/^(Send|Queue)$/).click();
  await expect(chat.alert).toContainText(
    "Wait for the active turn to finish before compacting context.",
  );

  await control.releaseGate("work");
  await expect(chat.replyText("Working... DONE")).toHaveCount(1);
  const calls = await control.getHarnessCalls();
  expect(calls).toHaveLength(1);
  expect(calls[0]!.steers).toEqual([]);
});
