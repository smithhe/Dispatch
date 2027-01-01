import { act, screen, waitFor, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import {
  apiError,
  createDeferred,
  createFakeWorkspace,
  makeProduct,
  type FakeWorkspace,
} from "../test/fakeClient";
import { currentUrl, renderApp } from "../test/renderWithClient";
import type { OwnerProductDetail } from "../types";

const findProduct = (name = "Core Platform") =>
  screen.findByRole("article", { name: `Product ${name}` });

/** Opens one of a product's dialogs from its card. */
async function openDialog(
  workspace: FakeWorkspace,
  button: string,
  dialogName: string,
) {
  const view = renderApp("/products", workspace.client);
  await view.user.click(
    within(await findProduct()).getByRole("button", { name: button }),
  );
  const dialog = within(screen.getByRole("dialog", { name: dialogName }));
  return { ...view, ...workspace, dialog };
}

describe("creating a product", () => {
  async function openForm() {
    const workspace = createFakeWorkspace();
    const view = renderApp("/products", workspace.client);
    await findProduct();
    await view.user.click(screen.getByRole("button", { name: "+ New Product" }));
    const form = within(screen.getByRole("dialog", { name: "New Product" }));
    return { ...view, ...workspace, form };
  }

  it("creates it with its first repositories and environments", async () => {
    const { form, user, client, state } = await openForm();
    client.createProduct.mockImplementation(async (body) => {
      const product = makeProduct({
        product_id: "prod_new",
        name: body.name,
        allowed_repositories: body.allowed_repositories ?? [],
      });
      state.products = [...state.products, product];
      return product;
    });
    await user.type(form.getByRole("textbox", { name: "Name" }), "Mobile App");
    expect(form.getByRole("textbox", { name: "Slug" })).toHaveValue("mobile-app");
    await user.type(
      form.getByRole("textbox", { name: "Description" }),
      "For phones.",
    );
    await user.click(form.getByText(/Initial Repositories & Environments/));
    await user.type(
      form.getByRole("textbox", { name: "Allowed Repositories" }),
      " Acme/Mobile {Enter}",
    );
    await user.type(
      form.getByRole("textbox", { name: "Allowed Environments" }),
      "production",
    );
    await user.selectOptions(
      form.getByRole("combobox", { name: "Initial environment tier" }),
      "production",
    );
    await user.click(form.getByRole("button", { name: "Add Env" }));
    expect(client.createProduct).not.toHaveBeenCalled();

    await user.click(form.getByRole("button", { name: "Create Product" }));

    expect(
      await screen.findByText('Created product "Mobile App".'),
    ).toBeVisible();
    expect(client.createProduct).toHaveBeenCalledExactlyOnceWith({
      name: "Mobile App",
      slug: "mobile-app",
      description: "For phones.",
      allowed_repositories: ["acme/mobile"],
      allowed_environments: [{ name: "production", tier: "production" }],
    });
    expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
    expect(
      within(await findProduct("Mobile App")).getByText("acme/mobile"),
    ).toBeVisible();
  });

  it("keeps a slug the owner chose", async () => {
    const { form, user } = await openForm();
    const slug = form.getByRole("textbox", { name: "Slug" });
    await user.type(slug, "app");

    await user.type(form.getByRole("textbox", { name: "Name" }), "Mobile App");

    expect(slug).toHaveValue("app");
  });

  it("needs a name of more than spaces", async () => {
    const { form, user, client } = await openForm();
    const name = form.getByRole("textbox", { name: "Name" });
    expect(name).toBeRequired();
    await user.type(name, "   ");

    await user.click(form.getByRole("button", { name: "Create Product" }));

    expect(form.getByRole("alert")).toHaveTextContent(
      "Product name is required.",
    );
    expect(client.createProduct).not.toHaveBeenCalled();
  });

  it("keeps the form when the server refuses it", async () => {
    const { form, user, client } = await openForm();
    client.createProduct.mockRejectedValue(
      apiError(409, "That slug is taken."),
    );
    await user.type(form.getByRole("textbox", { name: "Name" }), "Mobile App");
    await user.type(
      form.getByRole("textbox", { name: "Description" }),
      "For phones.",
    );

    await user.click(form.getByRole("button", { name: "Create Product" }));

    expect(await form.findByRole("alert")).toHaveTextContent(
      "That slug is taken.",
    );
    expect(form.getByRole("textbox", { name: "Name" })).toHaveValue("Mobile App");
    expect(form.getByRole("textbox", { name: "Description" })).toHaveValue(
      "For phones.",
    );
    expect(form.getByRole("button", { name: "Create Product" })).toBeEnabled();
  });
});

describe("editing a product", () => {
  it("saves the name, description, and status", async () => {
    const workspace = createFakeWorkspace();
    workspace.client.updateProduct.mockImplementation(async (_id, body) => {
      const product = makeProduct({
        name: body.name ?? undefined,
        status: body.status ?? "active",
      });
      workspace.state.products = [product];
      return product;
    });
    const { dialog, user, client } = await openDialog(
      workspace,
      "Edit Product",
      "Edit Product",
    );
    const name = dialog.getByRole("textbox", { name: "Name" });
    expect(name).toHaveValue("Core Platform");
    await user.clear(name);
    await user.type(name, "Platform");
    await user.selectOptions(
      dialog.getByRole("combobox", { name: "Status" }),
      "Paused",
    );

    await user.click(dialog.getByRole("button", { name: "Save Product" }));

    expect(await screen.findByText('Updated product "Platform".')).toBeVisible();
    expect(client.updateProduct).toHaveBeenCalledExactlyOnceWith("prod_core", {
      name: "Platform",
      description: "The main product.",
      status: "paused",
    });
    expect(within(await findProduct("Platform")).getByText("Paused")).toBeVisible();
  });

  it("keeps the changes when saving fails", async () => {
    const workspace = createFakeWorkspace();
    workspace.client.updateProduct.mockRejectedValue(
      apiError(409, "A ticket is still running."),
    );
    const { dialog, user } = await openDialog(
      workspace,
      "Edit Product",
      "Edit Product",
    );
    const status = dialog.getByRole("combobox", { name: "Status" });
    const description = dialog.getByRole("textbox", { name: "Description" });
    await user.type(description, " Retired.");
    await user.selectOptions(status, "Archived");

    await user.click(dialog.getByRole("button", { name: "Save Product" }));

    expect(await dialog.findByRole("alert")).toHaveTextContent(
      "A ticket is still running.",
    );
    expect(status).toHaveValue("archived");
    expect(description).toHaveValue("The main product. Retired.");
    expect(within(await findProduct()).getByText("Active")).toBeVisible();
  });
});

describe("the safety policy", () => {
  const openPolicy = (workspace = createFakeWorkspace()) =>
    openDialog(workspace, "Policy & Safety", "Core Platform");
  type Dialog = Awaited<ReturnType<typeof openPolicy>>["dialog"];

  const save = (dialog: Dialog) =>
    dialog.getByRole("button", { name: "Save Policy" });
  const autoMerge = (dialog: Dialog, repo: string) =>
    dialog.getByRole("checkbox", { name: `Auto-merge opt-in for ${repo}` });

  it("saves repositories, environments, and actions together", async () => {
    const { dialog, user, client, state } = await openPolicy();
    client.updateProductPolicy.mockImplementation(async (_id, body) => {
      const product = makeProduct(body as Partial<OwnerProductDetail>);
      state.products = [product];
      return product;
    });
    await user.type(
      dialog.getByRole("textbox", { name: "Add repository to prod_core" }),
      "Acme/Docs{Enter}",
    );
    await user.click(autoMerge(dialog, "acme/docs"));
    await user.click(
      dialog.getByRole("button", { name: "Remove environment staging" }),
    );
    await user.type(
      dialog.getByRole("textbox", {
        name: "New environment name for prod_core",
      }),
      "live",
    );
    await user.selectOptions(
      dialog.getByRole("combobox", {
        name: "New environment tier for prod_core",
      }),
      "production",
    );
    await user.click(dialog.getByRole("button", { name: "Add Env" }));
    await user.click(dialog.getByRole("checkbox", { name: "run tests" }));
    expect(dialog.getByText("Unsaved changes")).toBeVisible();
    expect(client.updateProductPolicy).not.toHaveBeenCalled();

    await user.click(save(dialog));

    expect(await dialog.findByText("Product policy saved.")).toBeVisible();
    expect(client.updateProductPolicy).toHaveBeenCalledExactlyOnceWith(
      "prod_core",
      {
        allowed_repositories: ["acme/core", "acme/docs"],
        auto_merge_repositories: ["acme/docs"],
        allowed_environments: [{ name: "live", tier: "production" }],
        allowed_actions: ["read_repo"],
      },
    );
    expect(dialog.queryByText("Unsaved changes")).not.toBeInTheDocument();
  });

  it("forgets the auto-merge of a removed repository", async () => {
    const { dialog, user, client } = await openPolicy(
      createFakeWorkspace({
        products: [
          makeProduct({
            allowed_repositories: ["acme/core"],
            auto_merge_repositories: ["acme/core"],
          }),
        ],
      }),
    );
    client.updateProductPolicy.mockResolvedValue(makeProduct());
    expect(autoMerge(dialog, "acme/core")).toBeChecked();

    await user.click(dialog.getByRole("button", { name: "Remove" }));
    await user.click(save(dialog));

    await waitFor(() =>
      expect(client.updateProductPolicy).toHaveBeenCalledWith(
        "prod_core",
        expect.objectContaining({
          allowed_repositories: [],
          auto_merge_repositories: [],
        }),
      ),
    );
  });

  it("keeps the changes when saving fails", async () => {
    const { dialog, user, client } = await openPolicy();
    client.updateProductPolicy.mockRejectedValue(
      apiError(422, "A project still uses run_tests."),
    );
    await user.click(dialog.getByRole("checkbox", { name: "run tests" }));
    await user.click(autoMerge(dialog, "acme/core"));

    await user.click(save(dialog));

    expect(await dialog.findByRole("alert")).toHaveTextContent(
      "A project still uses run_tests.",
    );
    expect(dialog.getByRole("checkbox", { name: "run tests" })).not.toBeChecked();
    expect(autoMerge(dialog, "acme/core")).toBeChecked();
    expect(dialog.getByText("Unsaved changes")).toBeVisible();
    expect(save(dialog)).toBeEnabled();
  });

  it("keeps changes made while an earlier save is under way", async () => {
    const { dialog, user, client } = await openPolicy();
    const saved = createDeferred<OwnerProductDetail>();
    client.updateProductPolicy.mockReturnValue(saved.promise);
    await user.click(dialog.getByRole("checkbox", { name: "run tests" }));
    await user.click(save(dialog));
    expect(save(dialog)).toBeDisabled();

    await user.click(autoMerge(dialog, "acme/core"));
    await act(async () =>
      saved.resolve(makeProduct({ allowed_actions: ["read_repo"] })),
    );

    expect(
      await dialog.findByText("Saved previous policy — unsaved edits remain."),
    ).toBeVisible();
    expect(autoMerge(dialog, "acme/core")).toBeChecked();
    expect(dialog.getByText("Unsaved changes")).toBeVisible();
  });

  // Limits can only be read here. A later change may make them editable.
  it("shows the product's limits", async () => {
    const { dialog } = await openPolicy();

    expect(dialog.getByText("15m stall · 1h soft · 4h hard")).toBeVisible();
    expect(
      dialog.getByText("4h active · 5 attempts · 3 reviews"),
    ).toBeVisible();
  });

  it("cannot be changed while the product is archived", async () => {
    const { dialog } = await openPolicy(
      createFakeWorkspace({ products: [makeProduct({ status: "archived" })] }),
    );

    expect(dialog.getByRole("status")).toHaveTextContent(
      "This product is archived.",
    );
    expect(save(dialog)).toBeDisabled();
    for (const checkbox of dialog.getAllByRole("checkbox")) {
      expect(checkbox).toBeDisabled();
    }
    for (const input of dialog.getAllByRole("textbox")) {
      expect(input).toBeDisabled();
    }
  });
});

describe("the list", () => {
  it.each([
    [/^Projects/, "/projects?productId=prod_core"],
    [/^Board/, "/board?productId=prod_core"],
  ])("opens a product's %s", async (name, url) => {
    const { user, history } = renderApp(
      "/products",
      createFakeWorkspace().client,
    );

    await user.click(
      within(await findProduct()).getByRole("button", { name }),
    );

    await waitFor(() => expect(currentUrl(history)).toBe(url));
  });

  it("explains a page it could not load, and can try again", async () => {
    const { client } = createFakeWorkspace();
    client.listProducts.mockRejectedValueOnce(apiError(401, "No session."));
    const { user } = renderApp("/products", client);
    expect(
      await screen.findByText(
        "Owner sign-in is required to view and manage products.",
      ),
    ).toBeVisible();

    await user.click(screen.getByRole("button", { name: "Retry" }));

    expect(await findProduct()).toBeVisible();
  });
});
