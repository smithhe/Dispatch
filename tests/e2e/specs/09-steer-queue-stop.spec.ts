import { expect, test } from "../fixtures/index.ts";

interface TurnList {
  turns: { id: string; status: string; turn_seq: number }[];
}

for (const agent of ["codex", "antigravity"] as const) {
  test(`Steer redirects the running turn on ${agent}`, async ({
    chat,
    control,
  }) => {
    await chat.start({ agent, title: "Steering" });
    await expect(chat.button("Steer")).toBeHidden();
    await chat.send("[[e2e:hold gate=work]]");
    await control.waitGate("work");
    await expect(chat.replyText("Working...")).toHaveCount(1);
    await expect(chat.button("Steer")).toBeHidden();

    await chat.composer.fill("use the cache");
    await expect(chat.button("Queue")).toBeVisible();
    await chat.button("Steer").click();
    for (const reload of [false, true]) {
      if (reload) await chat.reload();
      await expect(chat.lastReply).toContainText("STEERED:use the cache");
      await expect(chat.agentMessages).toHaveCount(1);
      await chat.expectIdle();
    }
    await expect(chat.composer).toHaveValue("");

    const calls = await control.getHarnessCalls();
    expect(calls).toHaveLength(1);
    expect(calls[0]!.steers).toEqual(["use the cache"]);
  });
}

test("Cursor cannot be steered, so a second message queues behind the turn", async ({
  chat,
  control,
}) => {
  await chat.start({ agent: "cursor", title: "Queueing" });
  await chat.send("[[e2e:hold gate=work]]");
  await control.waitGate("work");

  await chat.composer.fill("Then do this");
  await expect(chat.button("Queue")).toBeVisible();
  await expect(chat.button("Steer")).toBeHidden();
  await chat.send("Then do this");
  await expect(chat.panel.getByText("1 queued")).toBeVisible();
  expect(await control.getHarnessCalls()).toHaveLength(1);

  await control.releaseGate("work");
  for (const reload of [false, true]) {
    if (reload) await chat.reload();
    await expect(chat.agentMessages).toHaveCount(2);
    await expect(chat.agentMessages.nth(0)).toContainText("Working... DONE");
    await expect(chat.agentMessages.nth(1)).toContainText("ACK: Then do this");
    await chat.expectIdle();
  }
  const calls = await control.getHarnessCalls();
  expect(calls).toHaveLength(2);
  expect(calls.flatMap(({ steers }) => steers)).toEqual([]);
});

test("Stop keeps the partial reply, and the next turn works", async ({
  chat,
  control,
}) => {
  await chat.start({ agent: "codex", title: "Stopping" });
  await chat.send('[[e2e:stream chunks="Half of the answer|, and the rest" gate=never]]');
  await control.waitGate("never");
  await expect(chat.replyText("Half of the answer")).toHaveCount(1);

  await chat.button("Stop").click();
  for (const reload of [false, true]) {
    if (reload) await chat.reload();
    await expect(chat.replyText("Half of the answer")).toHaveCount(1);
    await expect(chat.lastReply).toContainText("Interrupted");
    await expect(chat.agentMessages).toHaveCount(1);
    await chat.expectIdle();
  }

  await chat.send("Carry on");
  await expect(chat.replyText("ACK: Carry on")).toHaveCount(1);
  await expect(chat.agentMessages).toHaveCount(2);
  const calls = await control.getHarnessCalls();
  expect(calls.map(({ interrupted }) => interrupted)).toEqual([true, false]);
});

test("a queued turn that is stopped never reaches the agent", async ({
  page,
  chat,
  control,
  api,
}) => {
  await chat.start({ agent: "codex", title: "Stopping the queue" });
  const sessionId = new URL(page.url()).searchParams.get("session");
  expect(sessionId).toBeTruthy();
  const turnsPath = `/api/v1/chat/sessions/${sessionId}/turns`;

  await chat.send("[[e2e:hold gate=work]]");
  await control.waitGate("work");
  await chat.send("Never run this");
  await chat.send("But do run this");
  await expect(chat.panel.getByText("2 queued")).toBeVisible();

  // The web app stops only the running turn, so the queued one is stopped through the API.
  const { turns } = await api.get<TurnList>(turnsPath);
  const queued = turns
    .filter(({ status }) => status === "queued")
    .sort((a, b) => a.turn_seq - b.turn_seq);
  expect(queued).toHaveLength(2);
  const stopped = await api.mutate(
    "POST",
    `${turnsPath}/${queued[0]!.id}/interrupt`,
    { data: { reason: "Changed my mind" } },
  );
  expect(stopped.status()).toBe(200);
  await expect(chat.panel.getByText("1 queued")).toBeVisible();
  await expect(chat.button("Stop")).toBeVisible();

  await control.releaseGate("work");
  for (const reload of [false, true]) {
    if (reload) await chat.reload();
    await expect(chat.replyText("ACK: But do run this")).toHaveCount(1);
    await expect(chat.replyText("Working... DONE")).toHaveCount(1);
    await expect(chat.replyText("ACK: Never run this")).toHaveCount(0);
    await chat.expectIdle();
  }
  const calls = await control.getHarnessCalls();
  expect(calls).toHaveLength(2);
  expect(calls.map(({ turn_id }) => turn_id)).not.toContain(queued[0]!.id);
});
