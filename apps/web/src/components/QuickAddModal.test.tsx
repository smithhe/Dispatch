import { act, screen, waitFor, within } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import {
  apiError,
  createDeferred,
  createFakeClient,
  makeAgent,
  makeProduct,
  makeProject,
  makeTicket,
  ORG_ID,
  toAgentSummary,
  toProductSummary,
  toProjectSummary,
  type FakeApiClient,
} from "../test/fakeClient";
import { currentUrl, renderWithClient } from "../test/renderWithClient";
import type { OwnerProductDetail, OwnerTicketSummary } from "../types";
import { QuickAddModal } from "./QuickAddModal";

const PRODUCTS = [
  makeProduct(),
  makeProduct({ product_id: "prod_site", name: "Website" }),
  makeProduct({ product_id: "prod_empty", name: "Sandbox" }),
];
const PROJECTS = [
  makeProject(),
  makeProject({ id: "proj_import", title: "Import" }),
  makeProject({ id: "proj_redesign", product_id: "prod_site", title: "Redesign" }),
];

function setup(
  client: FakeApiClient = createFakeClient(),
  products: OwnerProductDetail[] = PRODUCTS,
) {
  const onClose = vi.fn();
  const view = renderWithClient(
    <QuickAddModal
      open
      onClose={onClose}
      orgId={ORG_ID}
      products={products.map(toProductSummary)}
      projects={PROJECTS.map(toProjectSummary)}
      agents={[toAgentSummary(makeAgent())]}
    />,
    client,
  );
  return { ...view, client, onClose };
}

const title = () => screen.getByRole("textbox", { name: "Title" });
const product = () => screen.getByRole("combobox", { name: "Product" });
const project = () => screen.getByRole("combobox", { name: "Project" });
const createButton = () => screen.getByRole("button", { name: "Create Ticket" });
const optionNames = (select: HTMLElement) =>
  within(select)
    .getAllByRole("option")
    .map((option) => option.textContent);

describe("QuickAddModal", () => {
  it("creates the ticket as filled in, then opens it", async () => {
    const client = createFakeClient({
      createTicket: async () => makeTicket({ id: "tkt_new" }),
    });
    const { user, history, onClose } = setup(client);
    await user.type(title(), "  Ship the export ");
    await user.selectOptions(project(), "Import");
    await user.selectOptions(
      screen.getByRole("combobox", { name: "Initial Stage" }),
      "Ready",
    );
    await user.selectOptions(
      screen.getByRole("combobox", { name: "Kind" }),
      "non_code",
    );
    await user.selectOptions(
      screen.getByRole("combobox", { name: "Assignee (Optional)" }),
      "agent_ada",
    );
    await user.type(
      screen.getByRole("textbox", { name: "Description" }),
      "Nightly, as CSV.",
    );

    await user.click(createButton());

    await waitFor(() =>
      expect(currentUrl(history)).toBe("/board?ticket=tkt_new"),
    );
    expect(client.createTicket).toHaveBeenCalledExactlyOnceWith({
      org_id: ORG_ID,
      product_id: "prod_core",
      project_id: "proj_import",
      title: "Ship the export",
      description: "Nightly, as CSV.",
      kind: "non_code",
      stage: "ready",
      assigned_agent_id: "agent_ada",
    });
    expect(onClose).toHaveBeenCalledTimes(1);
  });

  it("drops a project that the newly chosen product does not have", async () => {
    const client = createFakeClient({
      createTicket: async () => makeTicket(),
    });
    const { user } = setup(client);
    await user.type(title(), "Ship it");
    await user.selectOptions(project(), "Import");

    await user.selectOptions(product(), "Website");

    expect(optionNames(project())).toEqual(["Redesign"]);
    expect(project()).toHaveDisplayValue("Redesign");
    await user.click(createButton());
    await waitFor(() =>
      expect(client.createTicket).toHaveBeenCalledWith(
        expect.objectContaining({
          product_id: "prod_site",
          project_id: "proj_redesign",
        }),
      ),
    );
  });

  it("sends nothing for a product without projects", async () => {
    const { user, client } = setup();
    await user.type(title(), "Ship it");

    await user.selectOptions(product(), "Sandbox");

    const projectId = screen.getByRole("textbox", { name: "Project" });
    expect(projectId).toHaveValue("");
    expect(projectId).toBeRequired();
    await user.click(createButton());
    expect(client.createTicket).not.toHaveBeenCalled();
  });

  it("creates one ticket however often it is submitted", async () => {
    const created = createDeferred<OwnerTicketSummary>();
    const client = createFakeClient({ createTicket: () => created.promise });
    const { user, history } = setup(client);
    await user.type(title(), "Ship it");

    await user.dblClick(createButton());
    const pending = await screen.findByRole("button", { name: "Creating..." });
    expect(pending).toBeDisabled();
    await user.click(pending);
    await user.type(title(), "{Enter}");

    expect(client.createTicket).toHaveBeenCalledTimes(1);
    await act(async () => created.resolve(makeTicket()));
    await waitFor(() =>
      expect(currentUrl(history)).toBe("/board?ticket=tkt_export"),
    );
  });

  it("asks for a title of more than spaces and keeps the rest", async () => {
    const { user, client } = setup();
    await user.type(title(), "   ");
    await user.type(
      screen.getByRole("textbox", { name: "Description" }),
      "Nightly.",
    );

    await user.click(createButton());

    expect(screen.getByRole("alert")).toHaveTextContent("Title is required.");
    expect(screen.getByRole("textbox", { name: "Description" })).toHaveValue(
      "Nightly.",
    );
    expect(client.createTicket).not.toHaveBeenCalled();
  });

  it("keeps everything typed when the server refuses, and can retry", async () => {
    const client = createFakeClient({
      createTicket: vi
        .fn()
        .mockRejectedValueOnce(apiError(409, "The project is stopped."))
        .mockResolvedValueOnce(makeTicket()),
    });
    const { user, history, onClose } = setup(client);
    await user.type(title(), "Ship it");
    await user.selectOptions(product(), "Website");
    await user.type(
      screen.getByRole("textbox", { name: "Description" }),
      "Nightly.",
    );

    await user.click(createButton());

    expect(await screen.findByRole("alert")).toHaveTextContent(
      "The project is stopped.",
    );
    expect(title()).toHaveValue("Ship it");
    expect(product()).toHaveDisplayValue("Website");
    expect(project()).toHaveDisplayValue("Redesign");
    expect(screen.getByRole("textbox", { name: "Description" })).toHaveValue(
      "Nightly.",
    );
    expect(onClose).not.toHaveBeenCalled();
    expect(currentUrl(history)).toBe("/");

    await user.click(createButton());
    await waitFor(() => expect(onClose).toHaveBeenCalledTimes(1));
  });

  it("offers archived products only as unavailable", () => {
    setup(createFakeClient(), [
      makeProduct({ status: "archived" }),
      makeProduct({ product_id: "prod_site", name: "Website" }),
    ]);

    expect(
      within(product()).getByRole("option", {
        name: "Core Platform (Archived)",
      }),
    ).toBeDisabled();
    expect(product()).toHaveDisplayValue("Website");
  });

  it("cannot be used once every product is archived", () => {
    setup(createFakeClient(), [makeProduct({ status: "archived" })]);

    expect(screen.getByRole("status")).toHaveTextContent(
      "All products are archived.",
    );
    expect(createButton()).toBeDisabled();
  });

  it("closes with Escape without creating anything", async () => {
    const { user, client, onClose } = setup();
    await user.type(title(), "Ship it");

    await user.keyboard("{Escape}");

    expect(onClose).toHaveBeenCalledTimes(1);
    expect(client.createTicket).not.toHaveBeenCalled();
  });
});
