import type { OwnerApi } from "../fixtures/api.ts";
import { expect, test } from "../fixtures/index.ts";
import { AGENTS, type AgentKey } from "../pages/chat.ts";
import { CommsPage } from "../pages/comms.ts";

const { codex, antigravity, cursor } = AGENTS;

/**
 * Opens a room that belongs to a product, whose approvals go to the inbox. The web app creates
 * such rooms only from an existing chat, so this one is created through the API.
 */
async function openProductRoom(
  api: OwnerApi,
  comms: CommsPage,
  title: string,
  agents: AgentKey[],
): Promise<void> {
  const response = await api.mutate("POST", "/api/v1/comms/rooms", {
    data: {
      title,
      product_id: "prod_dispatch",
      participant_agent_ids: agents.map((agent) => AGENTS[agent].id),
    },
  });
  expect(response.ok(), await response.text()).toBe(true);
  await comms.goto();
  await comms.openRoom(title);
}

test("a message reaches only the agents it mentions", async ({
  page,
  comms,
  control,
}) => {
  await comms.goto();
  await comms.createRoom("Standup", ["codex", "antigravity", "cursor"]);

  await comms.post(`@${codex.name} status please`);
  await expect(
    comms.message(codex.name, `ACK: @${codex.name} status please`),
  ).toHaveCount(1);
  let calls = await control.getHarnessCalls();
  expect(calls.map(({ agent_id }) => agent_id)).toEqual([codex.id]);

  // The second agent answers the first one's reply, which mentions nobody.
  await control.clearHarnessCalls();
  await comms.post(
    `@${cursor.name} @${antigravity.name} [[e2e:stream chunks="All good"]]`,
  );
  for (const reload of [false, true]) {
    if (reload) await page.reload();
    await expect(
      comms.transcript.getByText("All good", { exact: true }),
    ).toHaveCount(1);
    await expect(
      comms.transcript.getByText("ACK: All good", { exact: true }),
    ).toHaveCount(1);
  }
  calls = await control.getHarnessCalls();
  expect(calls.map(({ agent_id }) => agent_id).sort()).toEqual(
    [antigravity.id, cursor.id].sort(),
  );
});

test("an agent that mentions another agent hands it the next turn", async ({
  comms,
  control,
}) => {
  await comms.goto();
  await comms.createRoom("Handoff", ["codex", "antigravity", "cursor"]);
  await comms.post(
    `@${codex.name} [[e2e:reply to="@${antigravity.name}" text="please review"]]`,
  );
  await expect(
    comms.message(codex.name, `@${antigravity.name} please review`),
  ).toHaveCount(1);
  await expect(
    comms.message(antigravity.name, `ACK: @${antigravity.name} please review`),
  ).toHaveCount(1);
  const calls = await control.getHarnessCalls();
  expect(calls.map(({ agent_id }) => agent_id)).toEqual([
    codex.id,
    antigravity.id,
  ]);
});

test("turns in one room wait for each other and keep their own text", async ({
  page,
  comms,
  control,
}) => {
  await comms.goto();
  await comms.createRoom("One at a time", ["codex", "antigravity"]);
  await comms.post(
    `@${codex.name} [[e2e:stream chunks="Codex starts, |Codex ends" gate=first]]`,
  );
  await control.waitGate("first");
  await expect(comms.live("codex")).toContainText("Codex starts,");

  await comms.post(`@${antigravity.name} your turn next`);
  await expect(comms.room.getByLabel("Queued agent turns")).toContainText(
    antigravity.name,
  );
  await page.reload();
  await expect(comms.live("codex")).toContainText("Codex starts,");
  await expect(comms.live("antigravity")).toBeHidden();
  expect(await control.getHarnessCalls()).toHaveLength(1);

  await control.releaseGate("first");
  for (const reload of [false, true]) {
    if (reload) await page.reload();
    await expect(
      comms.message(codex.name, "Codex starts, Codex ends"),
    ).toHaveCount(1);
    // The queued agent starts from the finished reply, not from the half it could see before.
    await expect(
      comms.message(antigravity.name, "ACK: Codex starts, Codex ends"),
    ).toHaveCount(1);
    await expect(comms.room.getByLabel("Queued agent turns")).toBeHidden();
  }
});

test("rooms stream side by side, and a reload mixes nothing up", async ({
  page,
  context,
  comms,
  control,
}) => {
  await comms.goto();
  await comms.createRoom("Room A", ["codex"]);
  await comms.post(
    `@${codex.name} [[e2e:stream chunks="Alpha one, |alpha two" gate=alpha]]`,
  );
  await control.waitGate("alpha");
  const roomA = page.url();

  const other = new CommsPage(await context.newPage());
  await other.goto();
  await other.createRoom("Room B", ["antigravity"]);
  await other.post(
    `@${antigravity.name} [[e2e:stream chunks="Beta one, |beta two" gate=beta]]`,
  );
  await control.waitGate("beta");

  for (const reload of [false, true]) {
    if (reload) await Promise.all([page.reload(), other.page.reload()]);
    await expect(comms.live("codex")).toContainText("Alpha one,");
    await expect(other.live("antigravity")).toContainText("Beta one,");
    await expect(comms.transcript).not.toContainText("Beta");
    await expect(other.transcript).not.toContainText("Alpha");
  }

  // Finish them in the opposite order.
  await control.releaseGate("beta");
  await expect(
    other.message(antigravity.name, "Beta one, beta two"),
  ).toHaveCount(1);
  await expect(comms.live("codex")).toContainText("Alpha one,");
  await expect(comms.live("codex")).not.toContainText("alpha two");
  await control.releaseGate("alpha");
  await expect(comms.message(codex.name, "Alpha one, alpha two")).toHaveCount(1);

  await page.goto(roomA);
  await expect(comms.message(codex.name, "Alpha one, alpha two")).toHaveCount(1);
  await comms.openRoom("Room B");
  await expect(
    comms.message(antigravity.name, "Beta one, beta two"),
  ).toHaveCount(1);
  await expect(comms.transcript).not.toContainText("alpha two");
});

test.describe("approvals", () => {
  const ask = `@${codex.name} [[e2e:approval action="cargo test"]]`;

  test("in a workspace room are decided in the room alone", async ({
    page,
    comms,
    inbox,
  }) => {
    await comms.goto();
    await comms.createRoom("Workspace room", ["codex"]);
    await comms.post(ask);
    await expect(comms.approval).toBeVisible();
    await expect(
      comms.approval.getByRole("link", { name: "View in Inbox" }),
    ).toBeHidden();
    const roomUrl = page.url();
    await inbox.goto();
    await inbox.expectCounts(1, 0);

    await page.goto(roomUrl);
    await comms.approval
      .getByRole("textbox", { name: /^Approval note for / })
      .fill("Not on a Friday");
    await comms.approval.getByRole("button", { name: "Reject" }).click();
    for (const reload of [false, true]) {
      if (reload) await page.reload();
      await expect(
        comms.message(codex.name, "REJECTED:Not on a Friday"),
      ).toHaveCount(1);
      await expect(
        comms.approval.getByRole("button", { name: "Approve" }),
      ).toBeHidden();
    }
  });

  test("in a product room can be decided in the room, which clears the inbox", async ({
    page,
    api,
    comms,
    inbox,
  }) => {
    await openProductRoom(api, comms, "Product room", ["codex"]);
    await comms.post(ask);
    await expect(
      comms.approval.getByRole("link", { name: "View in Inbox" }),
    ).toBeVisible();
    const roomUrl = page.url();
    await inbox.goto();
    await inbox.expectCounts(2, 0);

    await page.goto(roomUrl);
    await comms.approval.getByRole("button", { name: "Approve" }).click();
    await expect(comms.message(codex.name, "APPROVED:answered")).toHaveCount(1);
    await inbox.goto();
    await inbox.expectCounts(1, 1);
  });

  test("in a product room can be decided in the inbox, which clears the room", async ({
    page,
    api,
    comms,
    inbox,
  }) => {
    await openProductRoom(api, comms, "Product room", ["codex"]);
    await comms.post(ask);
    const roomUrl = page.url();
    await comms.approval.getByRole("link", { name: "View in Inbox" }).click();
    await expect(page).toHaveURL(/\/inbox\?card=/);
    const card = page.getByRole("region", { name: /^Decision Card: / });
    await expect(card).toContainText("cargo test");
    await card.getByRole("button", { name: "Accept", exact: true }).click();
    await inbox.expectCounts(1, 1);

    await page.goto(roomUrl);
    await expect(comms.message(codex.name, "APPROVED:answered")).toHaveCount(1);
    await expect(
      comms.approval.getByRole("button", { name: "Approve" }),
    ).toBeHidden();
  });
});

test("a paused room runs nothing until it is resumed", async ({
  page,
  comms,
  control,
}) => {
  await comms.goto();
  await comms.createRoom("Pausable", ["codex", "antigravity"]);
  await comms.post(`@${codex.name} [[e2e:hold gate=work]]`);
  await control.waitGate("work");
  await comms.post(`@${antigravity.name} wait for it`);
  await comms.button("Pause").click();
  await expect(comms.attentionBanner).toBeVisible();

  await control.releaseGate("work");
  await expect(comms.live("codex")).toBeHidden();
  await page.reload();
  await expect(comms.attentionBanner).toBeVisible();
  let calls = await control.getHarnessCalls();
  expect(calls.map(({ agent_id }) => agent_id)).toEqual([codex.id]);

  await comms.attentionBanner.getByRole("button", { name: "Resume" }).click();
  await expect(comms.attentionBanner).toBeHidden();
  await expect(
    comms.message(antigravity.name, `ACK: @${antigravity.name} wait for it`),
  ).toHaveCount(1);
  calls = await control.getHarnessCalls();
  expect(calls.map(({ agent_id }) => agent_id)).toEqual([
    codex.id,
    antigravity.id,
  ]);
});

test("a closed room keeps its transcript and takes no more messages", async ({
  page,
  comms,
}) => {
  await comms.goto();
  await comms.createRoom("Wrapped up", ["codex"]);
  await comms.post(`@${codex.name} last words`);
  const reply = comms.message(codex.name, `ACK: @${codex.name} last words`);
  await expect(reply).toHaveCount(1);
  await comms.button("Close Room").click();

  for (const reload of [false, true]) {
    if (reload) await page.reload();
    await expect(
      comms.room.getByText("This room is closed. Transcript is read-only."),
    ).toBeVisible();
    await expect(reply).toHaveCount(1);
    await expect(comms.composer).toBeHidden();
    await expect(comms.button("Close Room")).toBeHidden();
    await expect(comms.button("Invite Agent")).toBeHidden();
  }
});

test("an invited agent can be mentioned, and an opening message starts the room", async ({
  comms,
  control,
}) => {
  await comms.goto();
  // The gate works around a known race in the web app that this suite does not cover: the page
  // caches the "room created" response without refetching it, so a reply that finishes before that
  // response is handled stays hidden until a reload. Here the reply waits until the room is shown.
  await comms.createRoom(
    "Growing room",
    ["codex"],
    `@${codex.name} [[e2e:stream chunks="Kicking |off" gate=open]]`,
  );
  await control.waitGate("open");
  await control.releaseGate("open");
  await expect(comms.message(codex.name, "Kicking off")).toHaveCount(1);

  await comms.button("Invite Agent").click();
  const dialog = comms.page.getByRole("dialog", {
    name: "Invite Agent to Room",
  });
  await dialog.getByRole("combobox").selectOption(cursor.id);
  await dialog.getByRole("button", { name: "Invite Agent" }).click();
  await expect(dialog).toBeHidden();
  await comms.post(`@${cursor.name} welcome`);
  await expect(
    comms.message(cursor.name, `ACK: @${cursor.name} welcome`),
  ).toHaveCount(1);
  const calls = await control.getHarnessCalls();
  expect(calls.map(({ agent_id }) => agent_id)).toEqual([codex.id, cursor.id]);
});
