import { act, screen, waitFor, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import {
  apiError,
  createDeferred,
  createFakeWorkspace,
  makeProduct,
  makeProject,
  makeRoutine,
  ORG_ID,
} from "../test/fakeClient";
import { renderApp } from "../test/renderWithClient";
import type { OwnerRoutineItem } from "../types";

const findRoutine = (name = "Dependency audit") =>
  screen.findByRole("article", { name: `Routine ${name}` });

describe("creating a routine", () => {
  async function openForm(workspace = createFakeWorkspace()) {
    const view = renderApp("/routines", workspace.client);
    await view.user.click(
      await screen.findByRole("button", { name: "+ New Routine" }),
    );
    const form = within(screen.getByRole("dialog", { name: "New Routine" }));
    // Products may still be loading when the dialog opens.
    await form.findByRole("option", { name: "Core Platform" });
    return { ...view, ...workspace, form };
  }
  type Form = Awaited<ReturnType<typeof openForm>>["form"];

  const field = (form: Form, name: string) =>
    form.getByRole("textbox", { name });
  const create = (form: Form) =>
    form.getByRole("button", { name: "Create Routine" });

  it("schedules the routine and lists it", async () => {
    const { form, user, client, state } = await openForm();
    client.createRoutine.mockImplementation(async (body) => {
      const routine = makeRoutine({
        id: "routine_new",
        name: body.name,
        schedule_cron: body.schedule_cron,
        prompt_template: body.prompt_template,
      });
      state.routines = [routine];
      return routine;
    });
    await user.type(field(form, "Routine Name"), " Weekly triage ");
    await user.clear(field(form, "Cron (5-field)"));
    await user.type(field(form, "Cron (5-field)"), "30 8 * * 1");
    await user.type(field(form, "Prompt Template"), "Sort the new tickets.");
    await user.selectOptions(
      form.getByRole("combobox", { name: "Project (optional)" }),
      "Launch",
    );
    await user.selectOptions(
      form.getByRole("combobox", { name: "Agent (optional)" }),
      "Ada Builder",
    );

    await user.click(create(form));

    expect(
      await screen.findByText('Scheduled routine "Weekly triage" (30 8 * * 1).'),
    ).toBeVisible();
    expect(client.createRoutine).toHaveBeenCalledExactlyOnceWith({
      org_id: ORG_ID,
      product_id: "prod_core",
      project_id: "proj_launch",
      assigned_agent_id: "agent_ada",
      name: "Weekly triage",
      schedule_cron: "30 8 * * 1",
      prompt_template: "Sort the new tickets.",
      enabled: true,
    });
    expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
    const routine = within(await findRoutine("Weekly triage"));
    expect(routine.getByText("Mondays at 08:30")).toBeVisible();
    expect(routine.getByText("Enabled")).toBeVisible();
  });

  it.each(["Routine Name", "Cron (5-field)", "Prompt Template"])(
    "does not submit without the %s",
    async (missing) => {
      const { form, user, client } = await openForm();
      await user.type(field(form, "Routine Name"), "Weekly triage");
      await user.type(field(form, "Prompt Template"), "Sort the new tickets.");
      await user.clear(field(form, missing));

      await user.click(create(form));

      expect(form.getByRole("alert")).toHaveTextContent(
        "Name, 5-field cron schedule, and prompt are required.",
      );
      expect(client.createRoutine).not.toHaveBeenCalled();
    },
  );

  // The server checks the schedule. A later change may also check it before sending.
  it("shows why the server refused a schedule, which can then be corrected", async () => {
    const { form, user, client } = await openForm();
    client.createRoutine
      .mockRejectedValueOnce(
        apiError(422, "The schedule needs 5 fields.", "invalid_cron"),
      )
      .mockResolvedValueOnce(makeRoutine({ name: "Weekly triage" }));
    await user.type(field(form, "Routine Name"), "Weekly triage");
    await user.type(field(form, "Prompt Template"), "Sort the new tickets.");
    await user.clear(field(form, "Cron (5-field)"));
    await user.type(field(form, "Cron (5-field)"), "every monday");

    await user.click(create(form));

    expect(await form.findByRole("alert")).toHaveTextContent(
      "The schedule needs 5 fields.",
    );
    expect(field(form, "Routine Name")).toHaveValue("Weekly triage");
    expect(field(form, "Cron (5-field)")).toHaveValue("every monday");
    expect(field(form, "Prompt Template")).toHaveValue("Sort the new tickets.");

    await user.clear(field(form, "Cron (5-field)"));
    await user.type(field(form, "Cron (5-field)"), "0 9 * * 1");
    await user.click(create(form));
    await waitFor(() =>
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument(),
    );
  });

  it("offers only the chosen product's open projects", async () => {
    const { form, user } = await openForm(
      createFakeWorkspace({
        products: [
          makeProduct(),
          makeProduct({ product_id: "prod_site", name: "Website" }),
        ],
        projects: [
          makeProject(),
          makeProject({ id: "proj_old", title: "Old", status: "completed" }),
          makeProject({
            id: "proj_redesign",
            product_id: "prod_site",
            title: "Redesign",
          }),
        ],
      }),
    );
    const projects = form.getByRole("combobox", { name: "Project (optional)" });
    const names = () =>
      within(projects)
        .getAllByRole("option")
        .map((option) => option.textContent);
    await waitFor(() => expect(names()).toEqual(["None", "Launch"]));
    await user.selectOptions(projects, "Launch");

    await user.selectOptions(
      form.getByRole("combobox", { name: "Product" }),
      "Website",
    );

    expect(names()).toEqual(["None", "Redesign"]);
    expect(projects).toHaveDisplayValue("None");
  });

  it.each(["Cancel", "Escape"])("creates nothing on %s", async (way) => {
    const { form, user, client } = await openForm();
    await user.type(field(form, "Routine Name"), "Weekly triage");

    if (way === "Escape") await user.keyboard("{Escape}");
    else await user.click(form.getByRole("button", { name: way }));

    expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
    expect(client.createRoutine).not.toHaveBeenCalled();
  });
});

// Pausing is the only way to stop a routine, since it cannot be deleted yet.
describe("pausing and resuming", () => {
  it.each([
    { enabled: true, action: "Pause", before: "Enabled", after: "Paused" },
    { enabled: false, action: "Resume", before: "Paused", after: "Enabled" },
  ])(
    "switches a routine from $before to $after",
    async ({ enabled, action, before, after }) => {
      const workspace = createFakeWorkspace({
        routines: [makeRoutine({ enabled })],
      });
      workspace.client.updateRoutine.mockImplementation(async (_id, body) => {
        const routine = makeRoutine({ enabled: body.enabled ?? enabled });
        workspace.state.routines = [routine];
        return routine;
      });
      const { user } = renderApp("/routines", workspace.client);
      const routine = within(await findRoutine());
      expect(routine.getByText(before)).toBeVisible();

      await user.click(routine.getByRole("button", { name: action }));

      expect(await routine.findByText(after)).toBeVisible();
      expect(workspace.client.updateRoutine).toHaveBeenCalledExactlyOnceWith(
        "routine_audit",
        { enabled: !enabled },
      );
    },
  );

  it("leaves the routine as it was when the change fails", async () => {
    const { client } = createFakeWorkspace({ routines: [makeRoutine()] });
    const change = createDeferred<OwnerRoutineItem>();
    client.updateRoutine.mockReturnValue(change.promise);
    const { user } = renderApp("/routines", client);
    const routine = within(await findRoutine());

    await user.click(routine.getByRole("button", { name: "Pause" }));
    expect(routine.getByRole("button", { name: "Pause" })).toBeDisabled();
    await act(async () =>
      change.reject(apiError(409, "The product is archived.")),
    );

    expect(await screen.findByRole("alert")).toHaveTextContent(
      "The product is archived.",
    );
    expect(routine.getByText("Enabled")).toBeVisible();
    expect(routine.getByRole("button", { name: "Pause" })).toBeEnabled();
  });
});

describe("the list", () => {
  it("says when there are no routines", async () => {
    renderApp("/routines", createFakeWorkspace().client);

    expect(
      await screen.findByRole("heading", { name: "No Routines Configured" }),
    ).toBeVisible();
  });

  it("explains a page it could not load, and can try again", async () => {
    const { client } = createFakeWorkspace({ routines: [makeRoutine()] });
    client.listRoutines.mockRejectedValueOnce(apiError(401, "No session."));
    const { user } = renderApp("/routines", client);
    expect(
      await screen.findByText(
        "Owner sign-in is required to view Recurring Schedules.",
      ),
    ).toBeVisible();

    await user.click(screen.getByRole("button", { name: "Retry" }));

    expect(await findRoutine()).toBeVisible();
  });
});
