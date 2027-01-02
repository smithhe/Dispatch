import { screen, waitFor, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import {
  apiError,
  createFakeWorkspace,
  makeProduct,
  makeProject,
  NOW,
  ORG_ID,
} from "../test/fakeClient";
import { currentUrl, renderApp } from "../test/renderWithClient";

const findProject = (title: string) =>
  screen.findByRole("article", { name: `Project ${title}` });

describe("creating a project", () => {
  async function openForm(workspace = createFakeWorkspace()) {
    const view = renderApp("/projects", workspace.client);
    await findProject("Launch");
    await view.user.click(screen.getByRole("button", { name: "+ New Project" }));
    const form = within(screen.getByRole("dialog", { name: "New Project" }));
    // Products may still be loading when the dialog opens.
    await form.findByRole("checkbox", { name: "acme/core" });
    return { ...view, ...workspace, form };
  }
  type Form = Awaited<ReturnType<typeof openForm>>["form"];

  const title = (form: Form) => form.getByRole("textbox", { name: "Title" });
  const activeTime = (form: Form) =>
    form.getByRole("spinbutton", { name: "Active Time (hrs)" });
  const maxAttempts = (form: Form) =>
    form.getByRole("spinbutton", { name: "Max Attempts" });
  const reviewRounds = (form: Form) =>
    form.getByRole("spinbutton", { name: "Review Rounds" });
  const create = (form: Form) =>
    form.getByRole("button", { name: "Create Project" });

  it("grants nothing until the owner chooses a scope and limits", async () => {
    const { form } = await openForm();

    for (const checkbox of form.getAllByRole("checkbox")) {
      expect(checkbox).not.toBeChecked();
    }
    expect(activeTime(form)).toHaveValue(null);
    expect(maxAttempts(form)).toHaveValue(null);
    expect(reviewRounds(form)).toHaveValue(null);
  });

  it("asks for each missing part in turn, then creates the project", async () => {
    const { form, user, client, state } = await openForm();
    client.createProject.mockImplementation(async ({ title }) => {
      const project = makeProject({ id: "proj_new", title });
      state.projects = [...state.projects, project];
      return project;
    });
    const expectError = async (message: string) => {
      await user.click(create(form));
      expect(form.getByRole("alert")).toHaveTextContent(message);
      expect(client.createProject).not.toHaveBeenCalled();
    };

    await expectError("Project title is required.");
    await user.type(title(form), " Harden sign-in ");
    await expectError("Select at least one repository for this project.");
    await user.click(form.getByRole("checkbox", { name: "acme/core" }));
    await expectError("Select at least one allowed action for this project.");
    await user.click(form.getByRole("checkbox", { name: "run tests" }));
    await expectError("Enter an active time guardrail");
    await user.type(activeTime(form), "1.5");
    await expectError("Max attempts must be an integer between 1 and 5.");
    await user.type(maxAttempts(form), "2");
    await expectError("Review rounds must be an integer between 1 and 3.");
    await user.type(reviewRounds(form), "1");
    await user.click(create(form));

    expect(
      await screen.findByText('Created project "Harden sign-in".'),
    ).toBeVisible();
    expect(client.createProject).toHaveBeenCalledExactlyOnceWith({
      org_id: ORG_ID,
      product_id: "prod_core",
      title: "Harden sign-in",
      description: undefined,
      allowed_repositories: ["acme/core"],
      allowed_environments: [],
      allowed_actions: ["run_tests"],
      guardrails: {
        max_active_secs: 5_400,
        max_attempts: 2,
        max_review_rounds: 1,
      },
    });
    expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
    expect(await findProject("Harden sign-in")).toBeVisible();
  });

  it("takes the whole scope and the exact limits of the product", async () => {
    const product = makeProduct();
    const { form, user, client } = await openForm(
      createFakeWorkspace({
        products: [
          {
            ...product,
            // Not a round number of hours.
            project_guardrails: {
              ...product.project_guardrails,
              max_active_secs: 10_001,
            },
          },
        ],
      }),
    );
    client.createProject.mockResolvedValue(makeProject());
    await user.type(title(form), "Everything");

    await user.click(form.getByRole("button", { name: "Select all" }));
    await user.click(form.getByRole("button", { name: "Use Product ceiling" }));
    await user.click(create(form));

    await waitFor(() =>
      expect(client.createProject).toHaveBeenCalledWith(
        expect.objectContaining({
          allowed_repositories: ["acme/core"],
          allowed_environments: [{ name: "staging", tier: "staging" }],
          allowed_actions: ["read_repo", "run_tests"],
          guardrails: {
            max_active_secs: 10_001,
            max_attempts: 5,
            max_review_rounds: 3,
          },
        }),
      ),
    );
  });

  it("does not send limits above the product's", async () => {
    const { form, user, client } = await openForm();
    await user.type(title(form), "Too much");
    await user.click(form.getByRole("button", { name: "Select all" }));
    await user.click(form.getByRole("button", { name: "Use Product ceiling" }));

    for (const field of [activeTime(form), maxAttempts(form), reviewRounds(form)]) {
      const allowed = (field as HTMLInputElement).value;
      await user.clear(field);
      await user.type(field, "99");
      await user.click(create(form));
      expect(field).toBeInvalid();
      await user.clear(field);
      await user.type(field, allowed);
    }

    expect(client.createProject).not.toHaveBeenCalled();
  });

  it("starts the scope again for another product", async () => {
    const { form, user } = await openForm(
      createFakeWorkspace({
        products: [
          makeProduct(),
          makeProduct({
            product_id: "prod_site",
            name: "Website",
            allowed_repositories: ["acme/site"],
          }),
        ],
      }),
    );
    await user.type(title(form), "Redesign");
    await user.click(form.getByRole("button", { name: "Select all" }));
    await user.click(form.getByRole("button", { name: "Use Product ceiling" }));

    await user.selectOptions(
      form.getByRole("combobox", { name: "Product" }),
      "Website",
    );

    expect(
      form.queryByRole("checkbox", { name: "acme/core" }),
    ).not.toBeInTheDocument();
    for (const checkbox of form.getAllByRole("checkbox")) {
      expect(checkbox).not.toBeChecked();
    }
    expect(activeTime(form)).toHaveValue(null);
    expect(title(form)).toHaveValue("Redesign");
  });

  it("keeps the form when the server refuses it", async () => {
    const { form, user, client } = await openForm();
    client.createProject.mockRejectedValue(
      apiError(409, "That title is taken."),
    );
    await user.type(title(form), "Launch");
    await user.click(form.getByRole("button", { name: "Select all" }));
    await user.click(form.getByRole("button", { name: "Use Product ceiling" }));

    await user.click(create(form));

    expect(await form.findByRole("alert")).toHaveTextContent(
      "That title is taken.",
    );
    expect(title(form)).toHaveValue("Launch");
    expect(form.getByRole("checkbox", { name: "acme/core" })).toBeChecked();
    expect(activeTime(form)).toHaveValue(4);
    expect(create(form)).toBeEnabled();
  });
});

describe("halting a project", () => {
  async function openHalt() {
    const workspace = createFakeWorkspace();
    const view = renderApp("/projects", workspace.client);
    await view.user.click(
      within(await findProject("Launch")).getByRole("button", {
        name: "Halt Project",
      }),
    );
    const dialog = within(
      screen.getByRole("dialog", { name: "Halt Project — Launch" }),
    );
    return { ...view, ...workspace, dialog };
  }
  const halted = (reason: string) => ({
    project_id: "proj_launch",
    scope: "project" as const,
    reason,
    affected_executions: 2,
    stopped_at: NOW,
  });

  it("records the reason and shows it on the project", async () => {
    const { dialog, user, client, state } = await openHalt();
    client.stopProject.mockImplementation(async () => {
      state.projects = [
        makeProject({ stopped: true, stop_reason: "Security audit" }),
      ];
      return halted("Security audit");
    });
    await user.type(
      dialog.getByRole("textbox", { name: "Reason" }),
      " Security audit ",
    );
    expect(client.stopProject).not.toHaveBeenCalled();

    await user.click(dialog.getByRole("button", { name: "Confirm Halt Project" }));

    expect(
      await screen.findByText(
        'Halted project "Launch" (2 active execution(s) cancelling).',
      ),
    ).toBeVisible();
    expect(client.stopProject).toHaveBeenCalledExactlyOnceWith("proj_launch", {
      reason: "Security audit",
    });
    const project = within(await findProject("Launch"));
    expect(await project.findByText("Stop reason: Security audit")).toBeVisible();
    expect(project.getByText("Stopped")).toBeVisible();
    expect(
      project.queryByRole("button", { name: "Halt Project" }),
    ).not.toBeInTheDocument();
  });

  // The server fills in a reason that is left out. A later change may require one here.
  it("sends no reason when only spaces are given", async () => {
    const { dialog, user, client } = await openHalt();
    client.stopProject.mockResolvedValue(halted("Stopped by owner"));
    await user.type(dialog.getByRole("textbox", { name: "Reason" }), "   ");

    await user.click(dialog.getByRole("button", { name: "Confirm Halt Project" }));

    await waitFor(() =>
      expect(client.stopProject).toHaveBeenCalledExactlyOnceWith("proj_launch", {
        reason: undefined,
      }),
    );
  });

  it("does nothing when cancelled", async () => {
    const { dialog, user, client } = await openHalt();
    await user.type(dialog.getByRole("textbox", { name: "Reason" }), "Oops");

    await user.click(dialog.getByRole("button", { name: "Cancel" }));

    expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
    expect(client.stopProject).not.toHaveBeenCalled();
  });

  it("keeps the reason when halting fails", async () => {
    const { dialog, user, client } = await openHalt();
    client.stopProject.mockRejectedValue(apiError(503, "Try again shortly."));
    const reason = dialog.getByRole("textbox", { name: "Reason" });
    await user.type(reason, "Security audit");

    await user.click(dialog.getByRole("button", { name: "Confirm Halt Project" }));

    expect(await dialog.findByRole("alert")).toHaveTextContent(
      "Try again shortly.",
    );
    expect(reason).toHaveValue("Security audit");
  });
});

describe("resuming a project", () => {
  const stopped = makeProject({ stopped: true, stop_reason: "Security audit" });
  const findResume = async () =>
    within(await findProject("Launch")).getByRole("button", {
      name: "Resume Project",
    });

  it("lets the project run again", async () => {
    const workspace = createFakeWorkspace({ projects: [stopped] });
    workspace.client.resumeProject.mockImplementation(async (project_id) => {
      workspace.state.projects = [makeProject()];
      return { project_id, resumed: true, resumed_at: NOW };
    });
    const { user } = renderApp("/projects", workspace.client);

    await user.click(await findResume());

    expect(
      await screen.findByText(
        'Resumed project "Launch" — new agent runs can start again.',
      ),
    ).toBeVisible();
    expect(workspace.client.resumeProject).toHaveBeenCalledExactlyOnceWith(
      "proj_launch",
    );
    const project = within(await findProject("Launch"));
    expect(
      await project.findByRole("button", { name: "Halt Project" }),
    ).toBeVisible();
    expect(
      project.queryByText("Stop reason: Security audit"),
    ).not.toBeInTheDocument();
  });

  it("stays halted when resuming fails", async () => {
    const { client } = createFakeWorkspace({ projects: [stopped] });
    client.resumeProject.mockRejectedValue(
      apiError(409, "The product is archived."),
    );
    const { user } = renderApp("/projects", client);

    await user.click(await findResume());

    expect(await screen.findByText("The product is archived.")).toBeVisible();
    expect(await findResume()).toBeEnabled();
  });
});

describe("the list", () => {
  it("shows one product's projects from a link, then all of them", async () => {
    const { client } = createFakeWorkspace({
      products: [
        makeProduct(),
        makeProduct({ product_id: "prod_site", name: "Website" }),
      ],
      projects: [
        makeProject(),
        makeProject({
          id: "proj_redesign",
          product_id: "prod_site",
          title: "Redesign",
        }),
      ],
    });
    const { user, history } = renderApp("/projects?productId=prod_site", client);
    await findProject("Redesign");
    expect(
      screen.queryByRole("article", { name: "Project Launch" }),
    ).not.toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Show all products" }));

    expect(await findProject("Launch")).toBeVisible();
    expect(currentUrl(history)).toBe("/projects");
  });

  it("opens a project's tickets on the board", async () => {
    const { client } = createFakeWorkspace();
    const { user, history } = renderApp("/projects", client);

    await user.click(
      within(await findProject("Launch")).getByRole("button", {
        name: /View Tickets/,
      }),
    );

    await waitFor(() =>
      expect(currentUrl(history)).toBe("/board?projectId=proj_launch"),
    );
  });

  it("explains a page it could not load, and can try again", async () => {
    const { client } = createFakeWorkspace();
    client.listProjects.mockRejectedValueOnce(apiError(401, "No session."));
    const { user } = renderApp("/projects", client);
    expect(
      await screen.findByText("Owner sign-in is required to view Projects."),
    ).toBeVisible();

    await user.click(screen.getByRole("button", { name: "Retry" }));

    expect(await findProject("Launch")).toBeVisible();
  });
});
