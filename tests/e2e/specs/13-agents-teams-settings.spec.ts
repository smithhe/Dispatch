import type { Locator, Page } from "@playwright/test";
import { expect, test } from "../fixtures/index.ts";
import { AGENTS } from "../pages/chat.ts";

const { codex, antigravity, cursor } = AGENTS;

const agentCard = (page: Page, name: string): Locator =>
  page.getByRole("article", { name: `Agent ${name}`, exact: true });

/** What the agent's card lists for `term`, such as its model. Meant for `expect.poll`. */
const property = (page: Page, name: string, term: string) => async () => {
  const card = agentCard(page, name);
  const terms = await card.getByRole("term").allTextContents();
  const definitions = await card.getByRole("definition").allTextContents();
  return definitions[terms.indexOf(term)];
};

async function configure(page: Page, name: string): Promise<Locator> {
  await agentCard(page, name).getByRole("button", { name: "Configure" }).click();
  const dialog = page.getByRole("dialog", { name: `Agent Settings — ${name}` });
  await expect(dialog).toBeVisible();
  return dialog;
}

async function saveConfig(dialog: Locator): Promise<void> {
  await dialog.getByRole("button", { name: "Save Config" }).click();
  await expect(dialog).toBeHidden();
}

test.describe("agents and teams", () => {
  test.beforeEach(async ({ page }) => {
    await page.goto("/agents");
  });

  test("the roster groups agents by team", async ({ page }) => {
    const core = page.getByRole("region", { name: "Team Core Engineering" });
    await expect(agentCard(page, codex.name).and(core.getByRole("article"))).toBeVisible();
    await expect(
      agentCard(page, antigravity.name).and(core.getByRole("article")),
    ).toBeVisible();
    const design = page.getByRole("region", { name: "Team Design & QA" });
    await expect(design.getByRole("article")).toHaveCount(1);
    await expect(
      agentCard(page, cursor.name).and(design.getByRole("article")),
    ).toBeVisible();
  });

  test("hiring needs a name, and the new agent joins its team", async ({
    page,
    chat,
  }) => {
    await page.getByRole("button", { name: "Hire Agent" }).click();
    const dialog = page.getByRole("dialog", { name: "Hire Agent" });
    const name = dialog.getByRole("textbox", { name: "Name" });
    const hire = dialog.getByRole("button", { name: "Hire Agent" });

    await hire.click();
    await expect(dialog).toBeVisible();
    await expect(name).toHaveJSProperty("validity.valid", false);
    await name.fill("   ");
    await hire.click();
    await expect(dialog.getByRole("alert")).toHaveText("Agent name is required.");

    await name.fill("QA Runner");
    await dialog
      .getByRole("combobox", { name: "Team" })
      .selectOption("team_design");
    await dialog
      .getByRole("combobox", { name: "Reports To (optional)" })
      .selectOption(cursor.id);
    await dialog
      .getByRole("combobox", { name: "Harness (1 per agent)" })
      .selectOption("codex");
    await hire.click();
    // The agent's settings open next, so its harness can be signed in.
    await expect(
      page.getByRole("dialog", { name: "Agent Settings — QA Runner" }),
    ).toBeVisible();

    await page.goto("/agents");
    await expect(page.getByRole("article", { name: /^Agent / })).toHaveCount(4);
    const design = page.getByRole("region", { name: "Team Design & QA" });
    await expect(
      agentCard(page, "QA Runner").and(design.getByRole("article")),
    ).toContainText(cursor.name);

    await chat.goto();
    await chat.hub.getByRole("button", { name: "New Chat" }).click();
    await expect(
      chat.newChatDialog
        .getByRole("combobox", { name: "Agent", exact: true })
        .getByRole("option", { name: /^QA Runner/ }),
    ).toBeAttached();
  });

  test("a reporting line shows on both agents and cannot form a loop", async ({
    page,
  }) => {
    let dialog = await configure(page, antigravity.name);
    await dialog
      .getByRole("combobox", { name: "Reports To" })
      .selectOption(codex.id);
    await saveConfig(dialog);

    await page.reload();
    await expect
      .poll(property(page, antigravity.name, "Reports to"))
      .toBe(codex.name);
    await expect
      .poll(property(page, codex.name, "Direct reports"))
      .toBe(antigravity.name);

    dialog = await configure(page, codex.name);
    const managers = dialog.getByRole("combobox", { name: "Reports To" });
    await expect(managers.getByRole("option", { name: /^Cursor/ })).toBeAttached();
    await expect(
      managers.getByRole("option", { name: /^Antigravity/ }),
    ).not.toBeAttached();
  });

  test("the model list comes from the agent's host, and the choice persists", async ({
    page,
  }) => {
    const shownModel = property(page, antigravity.name, "Model");
    await expect.poll(shownModel).toBe("Default");
    let dialog = await configure(page, antigravity.name);
    let model = dialog.getByRole("combobox", { name: "Model", exact: true });
    await expect(model.getByRole("option")).toHaveText([
      "Default (harness default)",
      "E2E Swift (default)",
      "E2E Deep",
    ]);
    await model.selectOption({ label: "E2E Deep" });
    await saveConfig(dialog);

    await page.reload();
    await expect.poll(shownModel).toMatch(/^e2e[- ]deep$/i);
    dialog = await configure(page, antigravity.name);
    model = dialog.getByRole("combobox", { name: "Model", exact: true });
    await expect(model).toHaveValue("e2e-deep");
  });

  test("a harness without its CLI says so instead of offering models", async ({
    page,
  }) => {
    const dialog = await configure(page, codex.name);
    const model = dialog.getByRole("combobox", { name: "Model", exact: true });
    await expect(model).toBeDisabled();
    await expect(model.getByRole("option")).toHaveText([
      "Harness CLI not found on host…",
    ]);
  });

  test("a disabled agent cannot be messaged until it is active again", async ({
    page,
    chat,
    control,
  }) => {
    await chat.start({ agent: "codex", title: "Before the break" });
    await chat.send("Hello");
    await expect(chat.replyText("ACK: Hello")).toHaveCount(1);
    const chatUrl = page.url();

    const setAvailability = async (label: string) => {
      await page.goto("/agents");
      const dialog = await configure(page, codex.name);
      await dialog
        .getByRole("combobox", { name: "Availability" })
        .selectOption({ label });
      await saveConfig(dialog);
      await expect
        .poll(property(page, codex.name, "Availability"))
        .toBe(label);
    };
    await setAvailability("Disabled");

    await page.goto(chatUrl);
    await expect(chat.replyText("ACK: Hello")).toHaveCount(1);
    await expect(chat.composer).toBeDisabled();
    await chat.hub.getByRole("button", { name: "New Chat" }).click();
    await expect(
      chat.newChatDialog
        .getByRole("combobox", { name: "Agent", exact: true })
        .getByRole("option", { name: /^Codex Builder/ }),
    ).not.toBeAttached();
    expect(await control.getHarnessCalls()).toHaveLength(1);

    await setAvailability("Active");
    await page.goto(chatUrl);
    await expect(chat.composer).toBeEnabled();
    await chat.send("Welcome back");
    await expect(chat.replyText("ACK: Welcome back")).toHaveCount(1);
  });
});

test.describe("settings", () => {
  const tabs = [
    ["general", "General", "General"],
    ["hosts", "Hosts", "Linked Hosts"],
    ["models", "Models", "Models"],
    ["linear", "Linear Sync", "Linear Sync"],
    ["system", "System & Auth", "System & Auth"],
  ] as const;

  test("every tab has its own link", async ({ page, settings }) => {
    for (const [id, tab, panel] of tabs) {
      await settings.goto(id);
      await expect(settings.tab(tab)).toHaveAttribute("aria-selected", "true");
      await expect(settings.panel(panel)).toBeVisible();
      await expect(page.getByRole("tabpanel")).toHaveCount(1);
    }
    await settings.tab("Hosts").click();
    await expect(page).toHaveURL(/[?&]tab=hosts/);
    await page.reload();
    await expect(settings.panel("Linked Hosts")).toBeVisible();
  });

  test("the theme applies everywhere and survives a reload", async ({
    page,
    settings,
    board,
  }) => {
    const background = () =>
      page.evaluate(() => getComputedStyle(document.body).backgroundColor);
    await settings.goto("general");
    await expect(settings.theme("Dark")).toHaveAttribute("aria-pressed", "true");
    const dark = await background();

    await settings.theme("Light").click();
    await expect(settings.theme("Light")).toHaveAttribute("aria-pressed", "true");
    await expect.poll(background).not.toBe(dark);
    const light = await background();

    await page.reload();
    await expect(settings.theme("Light")).toHaveAttribute("aria-pressed", "true");
    await expect.poll(background).toBe(light);
    await board.goto();
    await expect.poll(background).toBe(light);
  });

  test("the hosts panel shows the local host and the agents on it", async ({
    page,
    settings,
  }) => {
    await settings.goto("hosts");
    const host = page.getByRole("article", { name: "Host Local Host" });
    await expect(host).toContainText("Online");
    await expect(host).toContainText("3 agents assigned");
    await host
      .getByRole("link", { name: `Configure ${antigravity.name}` })
      .click();
    await expect(page).toHaveURL(/\/agents\?configure=agent_antigravity$/);
    await expect(
      page.getByRole("dialog", {
        name: `Agent Settings — ${antigravity.name}`,
      }),
    ).toBeVisible();
  });
});
