import { once } from "node:events";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { signIn } from "../fixtures/auth.ts";
import { expect, test } from "../fixtures/index.ts";
import { AGENTS } from "../pages/chat.ts";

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

test("a failed refresh keeps the transcript, the threads, and the live stream", async ({
  page,
  chat,
  control,
  guard,
}) => {
  let orgStreams = 0;
  page.on("request", (request) => {
    if (new URL(request.url()).pathname === "/api/v1/chat/stream") {
      orgStreams += 1;
    }
  });
  await chat.start({ agent: "codex", title: "Shaky server" });
  await chat.send('[[e2e:stream chunks="Hello |there, owner" gate=rest]]');
  await control.waitGate("rest");
  await expect(chat.lastReply).toContainText("Hello");

  // From here on, neither the open chat nor the list of chats can be read again.
  const reads = /\/api\/v1\/chat\/sessions(\/[^/?]+)?(\?.*)?$/;
  let refusedReads = 0;
  guard.expectHttpError(503, "GET", /^\/api\/v1\/chat\/sessions$/);
  guard.expectHttpError(503, "GET", /^\/api\/v1\/chat\/sessions\/[^/]+$/);
  await page.route(reads, async (route) => {
    if (route.request().method() !== "GET") return route.fallback();
    refusedReads += 1;
    await route.fulfill({
      status: 503,
      json: { error: "unavailable", message: "The store is offline." },
    });
  });
  await control.releaseGate("rest");
  const threadsAlert = chat.hub.getByRole("alert");
  await expect(chat.alert).toContainText(
    "Unable to refresh this chat: The store is offline.",
  );
  await expect(threadsAlert).toContainText(
    "Unable to refresh threads: The store is offline.",
  );
  await expect(chat.replyText("Hello there, owner")).toHaveCount(1);
  await expect(chat.ownerMessages).toHaveCount(1);
  await expect(chat.thread("Shaky server")).toBeVisible();
  expect(orgStreams, "the org stream must stay open").toBe(1);

  // The end of a turn is followed by a few more reads, which must not take Retry's place.
  await expect
    .poll(async () => {
      const before = refusedReads;
      await page.waitForTimeout(1_000);
      return refusedReads - before;
    })
    .toBe(0);
  await page.unroute(reads);
  await chat.alert.getByRole("button", { name: "Retry" }).click();
  await expect(chat.alert).toBeHidden();
  await threadsAlert.getByRole("button", { name: "Retry" }).click();
  await expect(threadsAlert).toBeHidden();
  await expect(chat.replyText("Hello there, owner")).toHaveCount(1);
  await chat.expectIdle();
  expect(orgStreams).toBe(1);
});

test("selecting the open chat again keeps what it has streamed", async ({
  page,
  chat,
  control,
}) => {
  await chat.start({ agent: "codex", title: "Twice selected" });
  await chat.send('[[e2e:stream chunks="In the hub, |done" gate=hub]]');
  await control.waitGate("hub");
  await expect(chat.lastReply).toContainText("In the hub,");
  await chat.thread("Twice selected").click();
  await expect(chat.lastReply).toContainText("In the hub,");
  await control.releaseGate("hub");
  await expect(chat.replyText("In the hub, done")).toHaveCount(1);
  await chat.expectIdle();

  // An agent's own drawer has its list of chats built in.
  await page.goto("/agents");
  await page
    .getByRole("article", { name: "Agent Codex Builder", exact: true })
    .getByRole("button", { name: "Chat", exact: true })
    .click();
  const drawer = page.getByRole("dialog", { name: "Chat with Codex Builder" });
  const transcript = drawer.getByRole("log");
  await drawer
    .getByRole("textbox", { name: /^Message / })
    .fill('[[e2e:stream chunks="In the drawer, |done" gate=drawer]]');
  await drawer.getByRole("button", { name: "Send", exact: true }).click();
  await control.waitGate("drawer");
  const streamed = transcript
    .getByRole("article", { name: "Codex Builder message" })
    .filter({ hasText: "In the drawer," });
  await expect(streamed).toHaveCount(1);
  await drawer
    .getByRole("complementary", { name: "Agent chat sessions list" })
    .getByRole("button", { name: /^Twice selected/ })
    .click();
  await expect(streamed).toHaveCount(1);
  await control.releaseGate("drawer");
  await expect(streamed).toContainText("In the drawer, done");
});

test("live updates say when they are down, and resume with the network", async ({
  page,
  api,
  shell,
  guard,
}) => {
  // A stream with something to tell answers at once, instead of with its first keepalive.
  for (const [path, data] of [
    [
      "/api/v1/chat/sessions",
      { agent_id: AGENTS.codex.id, scope_kind: "workspace", title: "Online" },
    ],
    [
      "/api/v1/comms/rooms",
      {
        title: "Online",
        participant_agent_ids: [AGENTS.codex.id, AGENTS.antigravity.id],
      },
    ],
  ] as const) {
    expect((await api.mutate("POST", path, { data })).ok()).toBe(true);
  }
  const orgStreams = /\/api\/v1\/(chat|comms\/events)\/stream/;
  const refusals = {
    "/api/v1/chat/stream": 0,
    "/api/v1/comms/events/stream": 0,
  };
  guard.expectHttpError(503, "GET", /^\/api\/v1\/chat\/stream$/);
  guard.expectHttpError(503, "GET", /^\/api\/v1\/comms\/events\/stream$/);
  await page.route(orgStreams, async (route) => {
    await route.fulfill({
      status: 503,
      json: { error: "unavailable", message: "Restarting." },
    });
    const { pathname } = new URL(route.request().url());
    refusals[pathname as keyof typeof refusals] += 1;
  });
  await page.goto("/board");
  const notice = page.getByText("Reconnecting live updates");
  await expect(notice).toBeVisible();
  await shell.open("Chat");
  await expect(notice).toBeVisible();

  // After its fourth refusal, a stream waits for at least 6 seconds. So one that is back within
  // 3 seconds has not just been retried in time: it was the network that brought it back.
  await expect
    .poll(() => Math.min(...Object.values(refusals)), {
      intervals: [100],
      timeout: 20_000,
    })
    .toBeGreaterThanOrEqual(4);
  await page.unroute(orgStreams);
  await page.evaluate(() => window.dispatchEvent(new Event("online")));
  await expect(notice).toBeHidden({ timeout: 3_000 });
});

test("nothing an agent writes reaches another host by itself", async ({
  page,
  chat,
  guard,
}) => {
  const contacts: string[] = [];
  const elsewhere = createServer((request, response) => {
    contacts.push(request.url ?? "");
    response.end();
  });
  elsewhere.on("connection", () => contacts.push("connection"));
  elsewhere.listen(0, "127.0.0.1");
  await once(elsewhere, "listening");
  const origin = `http://127.0.0.1:${(elsewhere.address() as AddressInfo).port}`;
  const preview = (...lines: string[]) =>
    ["```html-preview", ...lines, "```"].join("\n");
  // Names the host, so that a request to any other one is not taken for these.
  const url = `${origin.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}/`;
  const blocked = (directive: string) =>
    new RegExp(
      `'${url}[^']*' violates the following Content Security Policy directive: "${directive}`,
    );

  try {
    await chat.start({ agent: "codex", title: "Hostile content" });
    guard.expectConsoleError(blocked("frame-src 'none'"));
    guard.expectConsoleError(blocked("img-src"));
    guard.expectConsoleError(blocked("default-src 'none'"));
    guard.expectConsoleError(new RegExp(`^Fetch API cannot load ${url}`));
    // Codex replies with what it was sent, so each of these is in its message too.
    await chat.composer.fill(
      [
        "Report",
        `![Build chart](${origin}/image?secret)`,
        preview(
          `<meta http-equiv="refresh" content="0;url=${origin}/refresh?secret">`,
          `<img src="${origin}/preview-image?secret" alt="">`,
          '<p id="out">No script</p>',
          `<script>fetch("${origin}/fetch?secret").catch(() => {});`,
          'document.getElementById("out").textContent = "Script ran";</script>',
        ),
        preview(
          "<p>Leaving</p>",
          `<script>location.href = "${origin}/location?secret";</script>`,
        ),
      ].join("\n\n"),
    );
    const left = page.waitForEvent("console", {
      predicate: (message) => blocked("frame-src 'none'").test(message.text()),
    });
    await chat.button("Send").click();
    // The transcript follows the reply to its end, away from what this scrolls to before that.
    await expect(chat.agentMessages).toHaveCount(1);
    await chat.expectIdle();

    for (const message of [chat.ownerMessages, chat.lastReply]) {
      await expect(
        message.getByRole("link", { name: /^Build chart \(127\.0\.0\.1:/ }),
      ).toBeVisible();
      await expect(message.locator("img")).toHaveCount(0);
      // A preview only loads once it has been near the viewport, so until then the first frame
      // may be that of the second block. Both stay loaded from then on.
      const blocks = message.getByRole("group", {
        name: "HTML block view mode",
      });
      const frames = message.getByTitle("Sandboxed HTML visualization");
      await expect(blocks).toHaveCount(2);
      await blocks.first().scrollIntoViewIfNeeded();
      await expect(
        frames.first().contentFrame().getByText("Script ran", { exact: true }),
      ).toBeVisible();
      await blocks.last().scrollIntoViewIfNeeded();
      await expect(frames).toHaveCount(2);
      // Blocking its way out puts an error page in place of "Leaving", which shows that the
      // second preview of this message has loaded and tried to leave too.
      await expect
        .poll(async () => {
          const frame = await frames.last().elementHandle();
          try {
            return (await frame?.contentFrame())?.url();
          } finally {
            await frame?.dispose();
          }
        })
        .toBe("chrome-error://chromewebdata/");
    }
    await left;
    expect(contacts).toEqual([]);
  } finally {
    elsewhere.close();
  }
});
