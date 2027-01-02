import { expect, test } from "../fixtures/index.ts";
import { SEED_CARD, TICKETS } from "../fixtures/seed.ts";

test.describe("dashboard", () => {
  test("counts match the workspace and follow a board move", async ({
    page,
    board,
  }) => {
    const overview = page.getByRole("region", { name: "Workspace overview" });
    const stages = page.getByRole("region", {
      name: "Organization stage counts",
    });
    const expectStages = async (counts: Record<string, number>) => {
      for (const [stage, count] of Object.entries(counts)) {
        await expect(
          stages.getByRole("button", { name: `${stage} ${count}`, exact: true }),
        ).toBeVisible();
      }
    };

    await page.goto("/dashboard");
    await expectStages({ Ready: 1, "In Progress": 1, "In Review": 1 });
    await expect(
      overview.getByRole("button", { name: /^Needs Attention 1/ }),
    ).toContainText("1 decision");
    await expect(
      overview.getByRole("button", { name: /^In Flight 2/ }),
    ).toContainText("1 in progress · 1 in review");
    await expect(
      overview.getByRole("button", { name: /^Active Agents 0/ }),
    ).toContainText("3 of 3 online");
    const products = page.getByRole("region", { name: "Workspace products" });
    await expect(products).toContainText("Dispatch Platform");
    await expect(products).toContainText("Dispatch Mobile");

    await board.goto();
    await board.move(TICKETS.ready.title, "In Progress");
    await board.expectInColumn(TICKETS.ready.title, "In Progress");
    await page.goto("/dashboard");
    await expectStages({ Ready: 0, "In Progress": 2, "In Review": 1 });
  });

  test("the attention item leads to the inbox", async ({ page, inbox }) => {
    await page.goto("/dashboard");
    await page
      .getByRole("region", { name: "Attention Required" })
      .getByRole("listitem")
      .filter({ hasText: SEED_CARD.title })
      .click();
    await expect(page).toHaveURL(/\/inbox/);
    await expect(inbox.card(SEED_CARD.title)).toBeVisible();
  });
});

test.describe("projects", () => {
  test("a new project is listed and can be picked on the board", async ({
    page,
    board,
  }) => {
    await page.goto("/projects");
    await page.getByRole("button", { name: "+ New Project" }).click();
    const dialog = page.getByRole("dialog", { name: "New Project" });
    await dialog
      .getByRole("combobox", { name: "Product" })
      .selectOption({ label: "Dispatch Mobile" });
    await dialog.getByRole("textbox", { name: "Title" }).fill("Offline mode");
    await dialog
      .getByRole("textbox", { name: "Description" })
      .fill("Cache reads on the device.");
    // Scope and guardrails are opt-in: the form refuses to guess them.
    const create = dialog.getByRole("button", { name: "Create Project" });
    await create.click();
    await expect(dialog.getByRole("alert")).toContainText("repository");
    await dialog.getByRole("button", { name: "Select all" }).click();
    await create.click();
    await expect(dialog.getByRole("alert")).toContainText("guardrail");
    await dialog.getByRole("button", { name: "Use Product ceiling" }).click();
    await create.click();

    await expect(page.getByText('Created project "Offline mode".')).toBeVisible();
    await page.reload();
    const project = page.getByRole("article", { name: "Project Offline mode" });
    await expect(project).toContainText("Cache reads on the device.");

    await board.goto();
    await board.filter("project").selectOption({ label: "Offline mode" });
    await expect(page).toHaveURL(/[?&]projectId=/);
    await expect(board.cards).toHaveCount(0);
  });

  test("halting and resuming shows on the board and the dashboard", async ({
    page,
    board,
  }) => {
    const project = page.getByRole("article", { name: "Project Core Runtime" });
    const attention = page.getByRole("button", { name: /^Needs Attention/ });

    await page.goto("/projects");
    await project.getByRole("button", { name: "Halt Project" }).click();
    const dialog = page.getByRole("dialog", {
      name: "Halt Project — Core Runtime",
    });
    await dialog.getByRole("textbox", { name: "Reason" }).fill("Audit window");
    await dialog.getByRole("button", { name: "Confirm Halt Project" }).click();
    await expect(dialog).toBeHidden();
    await page.reload();
    await expect(project).toContainText("Stopped");
    await expect(project).toContainText("Audit window");

    await board.goto();
    for (const { title } of [TICKETS.ready, TICKETS.inProgress]) {
      await expect(board.card(title)).toContainText("Stopped");
    }
    await expect(board.card(TICKETS.inReview.title)).not.toContainText("Stopped");
    await page.goto("/dashboard");
    await expect(attention).toContainText("1 stopped");

    await page.goto("/projects");
    await project.getByRole("button", { name: "Resume Project" }).click();
    await expect(
      project.getByRole("button", { name: "Halt Project" }),
    ).toBeVisible();
    await board.goto();
    await expect(board.card(TICKETS.ready.title)).toBeVisible();
    await expect(board.card(TICKETS.ready.title)).not.toContainText("Stopped");
    await page.goto("/dashboard");
    await expect(attention).toBeVisible();
    await expect(attention).not.toContainText("stopped");
  });
});

test.describe("products", () => {
  test("creating and editing a product persists", async ({ page }) => {
    await page.goto("/products");
    await page.getByRole("button", { name: "+ New Product" }).click();
    const create = page.getByRole("dialog", { name: "New Product" });
    await create.getByRole("textbox", { name: "Name", exact: true }).fill("Docs Site");
    await create.getByRole("textbox", { name: "Slug" }).fill("docs-site");
    await create
      .getByRole("textbox", { name: "Description" })
      .fill("Public documentation.");
    await create.getByRole("button", { name: "Create Product" }).click();
    await expect(page.getByText('Created product "Docs Site".')).toBeVisible();

    await page
      .getByRole("article", { name: "Product Docs Site" })
      .getByRole("button", { name: "Edit Product" })
      .click();
    const edit = page.getByRole("dialog", { name: /^Edit Product/ });
    await edit.getByRole("textbox", { name: "Name" }).fill("Docs Portal");
    await edit
      .getByRole("textbox", { name: "Description" })
      .fill("Public documentation and guides.");
    await edit.getByRole("button", { name: "Save Product" }).click();
    await expect(edit).toBeHidden();

    await page.reload();
    await expect(
      page.getByRole("article", { name: "Product Docs Portal" }),
    ).toContainText("Public documentation and guides.");
    await expect(
      page.getByRole("article", { name: "Product Docs Site" }),
    ).toBeHidden();
  });

  test("policy edits persist", async ({ page }) => {
    const openPolicy = async () => {
      await page
        .getByRole("article", { name: "Product Dispatch Mobile" })
        .getByRole("button", { name: "Policy & Safety" })
        .click();
      const drawer = page.getByRole("dialog", { name: /Dispatch Mobile/ });
      await expect(drawer).toBeVisible();
      return drawer;
    };
    await page.goto("/products");
    let drawer = await openPolicy();
    await drawer
      .getByRole("textbox", { name: "Add repository to prod_mobile" })
      .fill("acme/mobile");
    await drawer.getByRole("button", { name: "Add Repo" }).click();
    await drawer
      .getByRole("checkbox", { name: "Auto-merge opt-in for acme/mobile" })
      .check();
    await drawer
      .getByRole("textbox", { name: "New environment name for prod_mobile" })
      .fill("prod-eu");
    await drawer
      .getByRole("combobox", { name: "New environment tier for prod_mobile" })
      .selectOption("production");
    await drawer.getByRole("button", { name: "Add Env" }).click();
    await drawer.getByRole("checkbox", { name: "run tests" }).uncheck();
    await expect(drawer.getByText("Unsaved changes")).toBeVisible();
    await drawer.getByRole("button", { name: "Save Policy" }).click();
    await expect(drawer.getByRole("status")).toBeVisible();
    await expect(drawer.getByText("Unsaved changes")).toBeHidden();

    await page.reload();
    drawer = await openPolicy();
    await expect(
      drawer.getByRole("checkbox", { name: "Auto-merge opt-in for acme/mobile" }),
    ).toBeChecked();
    await expect(
      drawer.getByRole("checkbox", {
        name: "Auto-merge opt-in for acme/dispatch",
      }),
    ).not.toBeChecked();
    await expect(
      drawer.getByRole("button", { name: "Remove environment prod-eu" }),
    ).toBeVisible();
    await expect(
      drawer.getByRole("checkbox", { name: "run tests" }),
    ).not.toBeChecked();
  });
});

test.describe("routines", () => {
  test("an invalid cron is refused without losing the form", async ({
    page,
    guard,
  }) => {
    guard.expectHttpError(400, "POST", /^\/api\/v1\/routines$/);
    await page.goto("/routines");
    await page.getByRole("button", { name: "+ New Routine" }).click();
    const dialog = page.getByRole("dialog", { name: "New Routine" });
    const cron = dialog.getByRole("textbox", { name: "Cron (5-field)" });
    const name = dialog.getByRole("textbox", { name: "Routine Name" });
    const prompt = dialog.getByRole("textbox", { name: "Prompt Template" });
    const create = dialog.getByRole("button", { name: "Create Routine" });

    await cron.fill("99 9 * * *");
    await name.fill("Nightly triage");
    await prompt.fill("Triage new issues.");
    await create.click();
    await expect(dialog.getByRole("alert")).toBeVisible();
    await expect(cron).toHaveValue("99 9 * * *");
    await expect(name).toHaveValue("Nightly triage");
    await expect(prompt).toHaveValue("Triage new issues.");

    await cron.fill("30 2 * * *");
    await create.click();
    await expect(dialog).toBeHidden();
    await expect(
      page.getByText('Scheduled routine "Nightly triage" (30 2 * * *).'),
    ).toBeVisible();
    await page.reload();
    const routines = page.getByRole("article", { name: /^Routine / });
    await expect(routines).toHaveCount(1);
    await expect(routines).toContainText("Nightly triage");
    await expect(routines).toContainText("30 2 * * *");
    await expect(routines).toContainText("Triage new issues.");
  });

  test("pausing and resuming persists", async ({ page, api }) => {
    const created = await api.mutate("POST", "/api/v1/routines", {
      data: {
        product_id: "prod_dispatch",
        name: "Weekday audit",
        schedule_cron: "0 9 * * 1-5",
        prompt_template: "Audit dependencies.",
      },
    });
    expect(created.ok()).toBe(true);

    await page.goto("/routines");
    const routine = page.getByRole("article", { name: "Routine Weekday audit" });
    await routine.getByRole("button", { name: "Pause" }).click();
    await expect(routine.getByText("Paused")).toBeVisible();
    await page.reload();
    await expect(routine.getByText("Paused")).toBeVisible();

    await routine.getByRole("button", { name: "Resume" }).click();
    await expect(routine.getByText("Enabled")).toBeVisible();
    await page.reload();
    await expect(routine.getByText("Enabled")).toBeVisible();
  });
});
