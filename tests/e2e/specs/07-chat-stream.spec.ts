import { signIn } from "../fixtures/auth.ts";
import { expect, test } from "../fixtures/index.ts";

test("a reply streams in before the turn ends, and is stored once", async ({
  chat,
  control,
}) => {
  await chat.start({ agent: "codex", title: "Streaming" });
  await chat.send('[[e2e:stream chunks="Hello |there, owner" gate=rest]]');
  await control.waitGate("rest");
  await expect(chat.lastReply).toContainText("Hello");
  await expect(chat.lastReply).not.toContainText("there, owner");
  await expect(chat.button("Stop")).toBeVisible();

  await control.releaseGate("rest");
  for (const reload of [false, true]) {
    if (reload) await chat.reload();
    await expect(chat.replyText("Hello there, owner")).toHaveCount(1);
    await expect(chat.agentMessages).toHaveCount(1);
    await expect(chat.ownerMessages).toHaveCount(1);
    await chat.expectIdle();
  }
});

test("a reload in the middle of a turn loses and repeats nothing", async ({
  chat,
  control,
}) => {
  await chat.start({ agent: "codex", title: "Reload mid-turn" });
  await chat.send("First, a finished turn");
  await expect(chat.replyText("ACK: First, a finished turn")).toHaveCount(1);
  await chat.send('[[e2e:stream chunks="Before reload, |after reload" gate=hold]]');
  await control.waitGate("hold");
  await expect(chat.lastReply).toContainText("Before reload,");

  await chat.reload();
  await expect(chat.replyText("Before reload,")).toHaveCount(1);
  await expect(chat.button("Stop")).toBeVisible();
  await expect(chat.agentMessages).toHaveCount(2);

  await control.releaseGate("hold");
  for (const reload of [false, true]) {
    if (reload) await chat.reload();
    await expect(chat.replyText("Before reload, after reload")).toHaveCount(1);
    await expect(chat.replyText("ACK: First, a finished turn")).toHaveCount(1);
    await expect(chat.agentMessages).toHaveCount(2);
    await expect(chat.ownerMessages).toHaveCount(2);
    await chat.expectIdle();
  }
  const calls = await control.getHarnessCalls();
  expect(calls, "a reload must not start the turn again").toHaveLength(2);
});

test("tool results stay with their turn after a reload", async ({
  chat,
}) => {
  await chat.start({ agent: "codex", title: "Tools" });
  await chat.send("[[e2e:tool name=lint result=ok]]");
  await expect(chat.replyText("TOOL:lint:ok")).toHaveCount(1);
  await chat.send("[[e2e:tool name=deploy result=fail]]");
  await expect(chat.replyText("TOOL:deploy:fail")).toHaveCount(1);

  for (const reload of [false, true]) {
    if (reload) await chat.reload();
    const groups = chat.transcript.getByRole("button", { name: /^Worked for / });
    await expect(groups).toHaveCount(2);
    await expect(groups.nth(0)).toContainText("1 tool call");
    await expect(groups.nth(0)).not.toContainText("failed");
    await expect(groups.nth(1)).toContainText(/1 tool call\s*\(1 failed\)/);
    // A failure is never folded away; a success is one click away.
    await expect(chat.transcript.getByText("deploy failed")).toBeVisible();
    const success = chat.transcript.getByText("lint succeeded");
    await expect(groups.nth(0)).toHaveAttribute("aria-expanded", "false");
    await expect(success).toBeHidden();
    await groups.nth(0).click();
    await expect(groups.nth(0)).toHaveAttribute("aria-expanded", "true");
    await expect(success).toBeVisible();
  }
});

test("a failed turn shows its error, and the next turn works", async ({
  chat,
}) => {
  await chat.start({ agent: "codex", title: "Failure" });
  await chat.send("[[e2e:fail retryable=true]]");
  for (const reload of [false, true]) {
    if (reload) await chat.reload();
    await expect(chat.agentMessages).toHaveCount(1);
    await expect(chat.lastReply).toContainText("scripted e2e provider failure");
    await expect(
      chat.lastReply.getByRole("button", { name: "Copy error details" }),
    ).toBeVisible();
    await chat.expectIdle();
  }

  await chat.send("Try again");
  await expect(chat.replyText("ACK: Try again")).toHaveCount(1);
  await expect(chat.agentMessages).toHaveCount(2);
});

test("a refused message is kept, and Retry sends it once", async ({
  context,
  stack,
  api,
  chat,
  control,
  guard,
}) => {
  await chat.start({ agent: "codex", title: "Expired session" });
  await chat.send("Signed in");
  await expect(chat.replyText("ACK: Signed in")).toHaveCount(1);

  // The session ends behind this tab's back.
  guard.expectHttpError(401, "GET", /^\/api\/v1\/auth\/csrf$/);
  guard.allowHttpError(401, "GET", /^\/api\/v1\//);
  expect((await api.mutate("POST", "/api/v1/auth/logout")).ok()).toBe(true);
  await chat.composer.fill("Please keep me");
  await chat.button("Send").click();
  const retry = chat.panel.getByRole("alert").getByRole("button", { name: "Retry" });
  await expect(retry).toBeVisible();
  await expect(chat.composer).toHaveValue("Please keep me");
  expect(await control.getHarnessCalls()).toHaveLength(1);

  // Signing in again in another tab is enough for Retry to go through.
  const otherTab = await context.newPage();
  await signIn(otherTab, stack);
  await otherTab.close();
  await retry.click();
  for (const reload of [false, true]) {
    if (reload) await chat.reload();
    await expect(chat.replyText("ACK: Please keep me")).toHaveCount(1);
    await expect(chat.ownerMessages).toHaveCount(2);
    await expect(chat.agentMessages).toHaveCount(2);
  }
  await expect(retry).toBeHidden();
  expect(await control.getHarnessCalls()).toHaveLength(2);
});

test("a message sent while offline goes out once the network is back", async ({
  context,
  chat,
  control,
  guard,
}) => {
  await chat.start({ agent: "codex", title: "Flaky network" });
  guard.expectOffline();
  await context.setOffline(true);
  await chat.composer.fill("Sent while offline");
  await chat.button("Send").click();
  await expect(chat.button("Sending...")).toBeVisible();
  expect(await control.getHarnessCalls()).toHaveLength(0);

  await context.setOffline(false);
  for (const reload of [false, true]) {
    if (reload) await chat.reload();
    await expect(chat.replyText("ACK: Sent while offline")).toHaveCount(1);
    await expect(chat.ownerMessages).toHaveCount(1);
    await expect(chat.agentMessages).toHaveCount(1);
  }
  expect(await control.getHarnessCalls()).toHaveLength(1);
});
