import { act, screen, waitFor, within } from "@testing-library/react";
import { beforeEach, describe, expect, it } from "vitest";
import {
  apiError,
  createDeferred,
  createFakeWorkspace,
  makeAgent,
  makeAgentAuth,
  makeAgentModels,
  makeHost,
  makeTeam,
  ORG_ID,
  type FakeWorkspace,
} from "../test/fakeClient";
import { currentUrl, renderApp } from "../test/renderWithClient";
import type { OwnerAgentDetail } from "../types";

// The roles on offer are a preference kept in the browser.
beforeEach(() => window.localStorage.clear());

const findAgent = (name = "Ada Builder") =>
  screen.findByRole("article", { name: `Agent ${name}` });
const optionNames = (select: HTMLElement) =>
  within(select)
    .getAllByRole("option")
    .map((option) => option.textContent);

/** Opens the settings of an agent from its card. */
async function openSettings(workspace: FakeWorkspace, name = "Ada Builder") {
  const view = renderApp("/agents", workspace.client);
  await view.user.click(
    within(await findAgent(name)).getByRole("button", { name: "Configure" }),
  );
  return { ...view, ...workspace, dialog: settingsDialog(name) };
}
const settingsDialog = (name: string) =>
  within(screen.getByRole("dialog", { name: `Agent Settings — ${name}` }));

/** Saves the settings of an agent that these tests change, the way the server does. */
function saveAgents({ client, state }: FakeWorkspace) {
  client.updateAgentConfig.mockImplementation(async (agentId, body) => {
    const current = state.agents.find(({ id }) => id === agentId)!;
    const saved: OwnerAgentDetail = {
      ...current,
      name: body.name ?? current.name,
      runtime: body.runtime_kind ?? current.runtime,
      host_id: body.host_id ?? current.host_id,
      chat_autonomy_mode: body.chat_autonomy_mode ?? current.chat_autonomy_mode,
      status: body.availability ?? current.status,
      model: body.model ?? current.model,
      reports_to: body.clear_reports_to
        ? undefined
        : (body.reports_to ?? current.reports_to),
    };
    state.agents = state.agents.map((agent) =>
      agent.id === agentId ? saved : agent,
    );
    return saved;
  });
}

describe("hiring an agent", () => {
  async function openForm(workspace = createFakeWorkspace()) {
    const view = renderApp("/agents", workspace.client);
    await screen.findByText(/\d agents? · \d teams?/);
    await view.user.click(screen.getByRole("button", { name: "Hire Agent" }));
    const form = within(screen.getByRole("dialog", { name: "Hire Agent" }));
    return { ...view, ...workspace, form };
  }
  type Form = Awaited<ReturnType<typeof openForm>>["form"];

  const name = (form: Form) => form.getByRole("textbox", { name: "Name" });
  const select = (form: Form, label: string) =>
    form.getByRole("combobox", { name: label });
  const hire = (form: Form) => form.getByRole("button", { name: "Hire Agent" });

  it("hires the agent, then opens its settings to sign in", async () => {
    const { form, user, client, state } = await openForm(
      createFakeWorkspace({
        hosts: [
          makeHost(),
          makeHost({ id: "host_lab", name: "Lab", kind: "remote" }),
        ],
      }),
    );
    client.createAgent.mockImplementation(async (body) => {
      const agent = makeAgent({
        id: "agent_new",
        name: body.name,
        role: body.role,
        runtime: body.runtime_kind,
        host_id: "host_lab",
        host_name: "Lab",
        harness_auth_status: "auth_required",
      });
      state.agents = [...state.agents, agent];
      return agent;
    });
    await user.type(name(form), " Quinn Tester ");
    await user.selectOptions(select(form, "Role"), "QA");
    await form.findByRole("option", { name: /^Lab/ });
    await user.selectOptions(select(form, "Host"), "host_lab");
    await user.selectOptions(
      select(form, "Harness (1 per agent)"),
      "antigravity",
    );
    await user.selectOptions(
      select(form, "Reports To (optional)"),
      "agent_ada",
    );

    await user.click(hire(form));

    expect(
      await screen.findByRole("dialog", {
        name: "Agent Settings — Quinn Tester",
      }),
    ).toBeVisible();
    expect(client.createAgent).toHaveBeenCalledExactlyOnceWith({
      org_id: ORG_ID,
      team_id: "team_core",
      name: "Quinn Tester",
      role: "QA",
      runtime_kind: "antigravity",
      host_id: "host_lab",
      chat_autonomy_mode: "approval_required",
      reports_to: "agent_ada",
    });
    expect(
      await settingsDialog("Quinn Tester").findByRole("button", {
        name: "Sign In with Browser",
      }),
    ).toBeEnabled();
  });

  it("needs a name of more than spaces", async () => {
    const { form, user, client } = await openForm();
    expect(name(form)).toBeRequired();
    await user.type(name(form), "   ");

    await user.click(hire(form));

    expect(form.getByRole("alert")).toHaveTextContent("Agent name is required.");
    expect(client.createAgent).not.toHaveBeenCalled();
  });

  it("needs a team to hire into", async () => {
    const { form, client } = await openForm(
      createFakeWorkspace({ teams: [], agents: [] }),
    );

    expect(
      form.getByText("Create a team before hiring an agent."),
    ).toBeVisible();
    expect(hire(form)).toBeDisabled();
    expect(client.createAgent).not.toHaveBeenCalled();
  });

  it("keeps the form when the server refuses, and hires only once", async () => {
    const { form, user, client } = await openForm();
    const hired = createDeferred<OwnerAgentDetail>();
    client.createAgent.mockReturnValue(hired.promise);
    await user.type(name(form), "Ada Builder");
    await user.selectOptions(select(form, "Role"), "QA");

    await user.dblClick(hire(form));
    await user.type(name(form), "{Enter}");
    expect(client.createAgent).toHaveBeenCalledTimes(1);
    await act(async () => hired.reject(apiError(409, "That name is taken.")));

    expect(await form.findByRole("alert")).toHaveTextContent(
      "That name is taken.",
    );
    expect(name(form)).toHaveValue("Ada Builder");
    expect(select(form, "Role")).toHaveValue("QA");
    expect(hire(form)).toBeEnabled();
  });

  it("says which harnesses the chosen host is missing", async () => {
    const { form, user } = await openForm(
      createFakeWorkspace({
        hosts: [
          makeHost(),
          makeHost({
            id: "host_lab",
            name: "Lab",
            kind: "remote",
            installed_runtimes: {
              codex: true,
              antigravity: false,
              cursor_cloud: false,
            },
          }),
        ],
      }),
    );
    const harness = select(form, "Harness (1 per agent)");
    expect(optionNames(harness).join()).not.toContain("not detected");

    await form.findByRole("option", { name: /^Lab/ });
    await user.selectOptions(select(form, "Host"), "host_lab");

    const harnesses = within(harness);
    expect(harnesses.getByRole("option", { name: "Codex" })).toBeVisible();
    for (const missing of ["Antigravity", "Cursor"]) {
      expect(
        harnesses.getByRole("option", {
          name: new RegExp(`^${missing}.* — CLI not detected on host$`),
        }),
      ).toBeVisible();
    }
  });
});

describe("the reporting hierarchy", () => {
  const ROOT = "(None — Root / Executive)";
  const TEAM = [
    makeAgent({
      id: "agent_cleo",
      name: "Cleo",
      role: "Architect",
      direct_report_ids: ["agent_ada"],
    }),
    makeAgent({ reports_to: "agent_cleo", direct_report_ids: ["agent_bo"] }),
    makeAgent({
      id: "agent_bo",
      name: "Bo",
      reports_to: "agent_ada",
      direct_report_ids: ["agent_cy"],
    }),
    makeAgent({ id: "agent_cy", name: "Cy", reports_to: "agent_bo" }),
    makeAgent({ id: "agent_dee", name: "Dee", status: "disabled" }),
  ];
  const managers = (dialog: ReturnType<typeof settingsDialog>) =>
    dialog.getByRole("combobox", { name: "Reports To" });

  it("shows who reports to whom", async () => {
    renderApp("/agents", createFakeWorkspace({ agents: TEAM }).client);
    const ada = within(await findAgent());
    const terms = ada.getAllByRole("term").map((term) => term.textContent);
    const detail = (term: string) =>
      ada.getAllByRole("definition")[terms.indexOf(term)];

    expect(detail("Reports to")).toHaveTextContent("Cleo");
    expect(detail("Direct reports")).toHaveTextContent("Bo");
  });

  it("never offers an agent itself, those below it, or the inactive", async () => {
    const { dialog } = await openSettings(createFakeWorkspace({ agents: TEAM }));

    expect(optionNames(managers(dialog))).toEqual([
      ROOT,
      "Cleo — Architect (Core)",
    ]);
  });

  it("still shows a manager who has become inactive", async () => {
    const { dialog } = await openSettings(
      createFakeWorkspace({
        agents: [
          makeAgent({ reports_to: "agent_dee" }),
          makeAgent({ id: "agent_dee", name: "Dee", status: "disabled" }),
        ],
      }),
    );

    expect(managers(dialog)).toHaveValue("agent_dee");
  });

  it("moves an agent to another manager and to none", async () => {
    const workspace = createFakeWorkspace({
      agents: [makeAgent(), makeAgent({ id: "agent_cleo", name: "Cleo" })],
    });
    saveAgents(workspace);
    const { user, client, dialog } = await openSettings(workspace);

    await user.selectOptions(managers(dialog), "agent_cleo");
    await user.click(dialog.getByRole("button", { name: "Save Config" }));
    await waitFor(() =>
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument(),
    );
    expect(client.updateAgentConfig).toHaveBeenLastCalledWith(
      "agent_ada",
      expect.objectContaining({ reports_to: "agent_cleo" }),
    );
    const card = within(await findAgent());
    expect(await card.findByText("Reports to")).toBeVisible();

    await user.click(card.getByRole("button", { name: "Configure" }));
    const again = settingsDialog("Ada Builder");
    await user.selectOptions(managers(again), ROOT);
    await user.click(again.getByRole("button", { name: "Save Config" }));
    await waitFor(() =>
      expect(client.updateAgentConfig).toHaveBeenLastCalledWith(
        "agent_ada",
        expect.objectContaining({ clear_reports_to: true }),
      ),
    );
  });
});

describe("model options", () => {
  const CURSOR = makeAgent({
    id: "agent_cam",
    name: "Cam Cursor",
    runtime: "cursor_cloud",
  });
  function createModelWorkspace() {
    const workspace = createFakeWorkspace({ agents: [makeAgent(), CURSOR] });
    workspace.client.listAgentModels.mockImplementation(async (agentId) =>
      agentId === CURSOR.id
        ? makeAgentModels(CURSOR, {
            models: [
              {
                id: "swift",
                display_name: "Swift",
                options: [
                  {
                    id: "context",
                    name: "Context",
                    default_value: "200k",
                    values: [
                      { value: "200k", label: "200K" },
                      { value: "1m", label: "1M" },
                    ],
                  },
                ],
              },
            ],
          })
        : makeAgentModels(makeAgent(), {
            models: [
              {
                id: "deep",
                display_name: "Deep",
                is_default: true,
                options: [
                  {
                    id: "effort",
                    name: "Effort",
                    default_value: "medium",
                    values: [
                      { value: "medium", label: "Medium" },
                      { value: "high", label: "High" },
                    ],
                  },
                ],
              },
              { id: "plain", display_name: "Plain" },
            ],
          }),
    );
    saveAgents(workspace);
    return workspace;
  }
  type Dialog = ReturnType<typeof settingsDialog>;
  const control = (dialog: Dialog, name: string) =>
    dialog.getByRole("combobox", { name });

  it("offers each harness's own models and capabilities", async () => {
    const workspace = createModelWorkspace();
    const { user, dialog } = await openSettings(workspace);
    await dialog.findByRole("option", { name: "Plain" });
    expect(optionNames(control(dialog, "Model"))).toEqual([
      "Default (harness default)",
      "Deep (default)",
      "Plain",
    ]);

    await user.selectOptions(control(dialog, "Model"), "Plain");
    expect(control(dialog, "Effort Level")).toBeDisabled();
    await user.selectOptions(control(dialog, "Model"), "Deep (default)");
    expect(optionNames(control(dialog, "Effort Level"))).toEqual([
      "Medium",
      "High",
    ]);
    expect(control(dialog, "Context Window")).toBeDisabled();

    await user.click(dialog.getByRole("button", { name: "Cancel" }));
    await user.click(
      within(await findAgent("Cam Cursor")).getByRole("button", {
        name: "Configure",
      }),
    );
    const cursor = settingsDialog("Cam Cursor");
    await cursor.findByRole("option", { name: "Swift" });
    expect(optionNames(control(cursor, "Model"))).toEqual([
      "Default (harness default)",
      "Swift",
    ]);
    await user.selectOptions(control(cursor, "Model"), "Swift");
    expect(control(cursor, "Context Window")).toBeEnabled();
    expect(control(cursor, "Effort Level")).toBeDisabled();
  });

  it("saves the chosen model with its capabilities", async () => {
    const workspace = createModelWorkspace();
    const { user, client, dialog } = await openSettings(workspace);
    await dialog.findByRole("option", { name: "Plain" });
    await user.selectOptions(control(dialog, "Model"), "Deep (default)");
    await user.selectOptions(control(dialog, "Effort Level"), "High");

    await user.click(dialog.getByRole("button", { name: "Save Config" }));

    await waitFor(() =>
      expect(client.updateAgentConfig).toHaveBeenCalledWith(
        "agent_ada",
        expect.objectContaining({ model: "deep[effort=high]" }),
      ),
    );
  });

  it("waits for a harness change to be saved before offering models", async () => {
    const { user, dialog } = await openSettings(createModelWorkspace());
    await dialog.findByRole("option", { name: "Plain" });

    await user.selectOptions(control(dialog, "Harness"), "antigravity");

    expect(control(dialog, "Model")).toBeDisabled();
    expect(
      dialog.getByText(
        "Save Harness changes first to discover models for the new harness.",
      ),
    ).toBeVisible();
  });

  it.each([
    ["auth_required", /Sign in to this agent's harness/],
    ["host_offline", /Host Local Host is offline/],
    ["binary_missing", /Install the harness CLI on Local Host/],
    ["error", /The harness crashed\./],
  ] as const)("explains missing models: %s", async (status, message) => {
    const workspace = createFakeWorkspace();
    workspace.client.listAgentModels.mockResolvedValue(
      makeAgentModels(makeAgent(), {
        status,
        error: status === "error" ? "The harness crashed." : undefined,
      }),
    );
    const { dialog } = await openSettings(workspace);

    expect(await dialog.findByText(message)).toBeVisible();
    expect(control(dialog, "Model")).toBeDisabled();
  });
});

describe("harness sign-in", () => {
  it.each([
    ["connected", "Connected"],
    ["auth_required", "Auth Required"],
    ["binary_missing", "CLI Not Found"],
    ["host_offline", "Host Offline"],
    ["error", "Error"],
  ] as const)("shows an agent that is %s as %s", async (status, label) => {
    const { client } = createFakeWorkspace({
      agents: [makeAgent({ harness_auth_status: status })],
    });
    const { user } = renderApp("/agents", client);

    await user.click(
      within(await findAgent()).getByRole("button", { name: label }),
    );

    const harness = await settingsDialog("Ada Builder").findByRole("region", {
      name: "Single-Harness Authentication for Ada Builder",
    });
    expect(within(harness).getByText(label)).toBeVisible();
  });

  it("offers sign-in only where it can work", async () => {
    const workspace = createFakeWorkspace();
    workspace.client.getAgentAuth.mockResolvedValue(
      makeAgentAuth(makeAgent(), {
        status: "host_offline",
        host_status: "offline",
      }),
    );
    const { dialog } = await openSettings(workspace);

    expect(
      await dialog.findByRole("button", { name: "Sign In with Browser" }),
    ).toBeDisabled();
    expect(
      dialog.getByRole("button", { name: "Test Connection" }),
    ).toBeDisabled();
  });
});

describe("agent settings", () => {
  const availability = (dialog: ReturnType<typeof settingsDialog>) =>
    dialog.getByRole("combobox", { name: "Availability" });

  it("disables an agent, which then cannot be a manager", async () => {
    const workspace = createFakeWorkspace({
      agents: [makeAgent(), makeAgent({ id: "agent_cleo", name: "Cleo" })],
    });
    saveAgents(workspace);
    const { user, client, dialog } = await openSettings(workspace);

    await user.selectOptions(availability(dialog), "Disabled");
    expect(client.updateAgentConfig).not.toHaveBeenCalled();
    await user.click(dialog.getByRole("button", { name: "Save Config" }));

    expect(
      await within(await findAgent()).findByText("Disabled"),
    ).toBeVisible();
    expect(client.updateAgentConfig).toHaveBeenCalledExactlyOnceWith(
      "agent_ada",
      expect.objectContaining({ availability: "disabled" }),
    );
    expect(screen.queryByRole("dialog")).not.toBeInTheDocument();

    await user.click(
      within(await findAgent("Cleo")).getByRole("button", { name: "Configure" }),
    );
    expect(
      optionNames(
        settingsDialog("Cleo").getByRole("combobox", { name: "Reports To" }),
      ),
    ).toEqual(["(None — Root / Executive)"]);
  });

  /** Changes the agent from somewhere else, and lets the open page find out. */
  async function changeElsewhere(
    { state }: FakeWorkspace,
    user: Awaited<ReturnType<typeof openSettings>>["user"],
    change: Partial<OwnerAgentDetail>,
  ) {
    state.agents = [makeAgent({ ...state.agents[0], ...change })];
    await user.click(screen.getByTitle("Refresh agent roster"));
    const shown = within(await findAgent()).getAllByRole("definition");
    await waitFor(() =>
      expect(shown.map((value) => value.textContent)).toContain("Disabled"),
    );
  }
  const saveConfig = (dialog: ReturnType<typeof settingsDialog>) =>
    dialog.getByRole("button", { name: "Save Config" });

  it("does not undo what changed elsewhere while it was open", async () => {
    const workspace = createFakeWorkspace({
      agents: [makeAgent({ chat_autonomy_mode: "auto_approve" })],
    });
    saveAgents(workspace);
    const { user, client, dialog } = await openSettings(workspace);

    await changeElsewhere(workspace, user, {
      status: "disabled",
      chat_autonomy_mode: "approval_required",
      model: "plain",
      role: "Reviewer",
    });
    const name = dialog.getByRole("textbox", { name: "Name" });
    await user.clear(name);
    await user.type(name, "Ada Lead");
    await user.click(saveConfig(dialog));

    await findAgent("Ada Lead");
    expect(client.updateAgentConfig).toHaveBeenCalledExactlyOnceWith(
      "agent_ada",
      { name: "Ada Lead", clear_host_id: false },
    );
    expect(workspace.state.agents[0]).toMatchObject({
      name: "Ada Lead",
      status: "disabled",
      chat_autonomy_mode: "approval_required",
      model: "plain",
      role: "Reviewer",
    });
  });

  it("still saves a field that was changed both here and elsewhere", async () => {
    const workspace = createFakeWorkspace();
    saveAgents(workspace);
    const { user, client, dialog } = await openSettings(workspace);

    await user.selectOptions(availability(dialog), "Paused");
    await changeElsewhere(workspace, user, { status: "disabled" });
    await user.click(saveConfig(dialog));

    await waitFor(() =>
      expect(client.updateAgentConfig).toHaveBeenCalledExactlyOnceWith(
        "agent_ada",
        { availability: "paused", clear_host_id: false },
      ),
    );
  });

  it("leaves no mode behind that a new harness cannot run", async () => {
    const workspace = createFakeWorkspace();
    saveAgents(workspace);
    const { user, client, dialog } = await openSettings(workspace);

    await changeElsewhere(workspace, user, {
      status: "disabled",
      chat_autonomy_mode: "auto_approve",
    });
    await user.selectOptions(
      dialog.getByRole("combobox", { name: "Harness" }),
      "antigravity",
    );
    await user.click(saveConfig(dialog));

    await waitFor(() =>
      expect(client.updateAgentConfig).toHaveBeenCalledExactlyOnceWith(
        "agent_ada",
        {
          runtime_kind: "antigravity",
          chat_autonomy_mode: "approval_required",
          clear_host_id: false,
        },
      ),
    );
  });

  const harness = (dialog: ReturnType<typeof settingsDialog>) =>
    dialog.getByRole("combobox", { name: "Harness" });
  const autonomy = (dialog: ReturnType<typeof settingsDialog>) =>
    dialog.getByRole("combobox", { name: "Chat Autonomy Mode" });

  it("does not widen a mode that was narrowed elsewhere", async () => {
    const workspace = createFakeWorkspace({
      agents: [makeAgent({ chat_autonomy_mode: "full_access" })],
    });
    saveAgents(workspace);
    const { user, client, dialog } = await openSettings(workspace);
    expect(autonomy(dialog)).toHaveValue("full_access");

    await changeElsewhere(workspace, user, {
      status: "disabled",
      chat_autonomy_mode: "auto_approve",
    });
    expect(autonomy(dialog)).toHaveValue("auto_approve");
    // The new harness could run the old mode, but not the one the agent has now.
    await user.selectOptions(harness(dialog), "antigravity");
    expect(autonomy(dialog)).toHaveValue("approval_required");
    await user.click(saveConfig(dialog));

    await waitFor(() =>
      expect(client.updateAgentConfig).toHaveBeenCalledExactlyOnceWith(
        "agent_ada",
        {
          runtime_kind: "antigravity",
          chat_autonomy_mode: "approval_required",
          clear_host_id: false,
        },
      ),
    );
  });

  it("saves a mode that was picked here, wider than the one set elsewhere", async () => {
    const workspace = createFakeWorkspace({
      agents: [makeAgent({ chat_autonomy_mode: "full_access" })],
    });
    saveAgents(workspace);
    const { user, client, dialog } = await openSettings(workspace);

    await changeElsewhere(workspace, user, {
      status: "disabled",
      chat_autonomy_mode: "auto_approve",
    });
    await user.selectOptions(harness(dialog), "antigravity");
    await user.selectOptions(autonomy(dialog), "full_access");
    await user.click(saveConfig(dialog));

    await waitFor(() =>
      expect(client.updateAgentConfig).toHaveBeenCalledExactlyOnceWith(
        "agent_ada",
        {
          runtime_kind: "antigravity",
          chat_autonomy_mode: "full_access",
          clear_host_id: false,
        },
      ),
    );
  });

  it("keeps the mode when the harness is switched there and back", async () => {
    const workspace = createFakeWorkspace({
      agents: [makeAgent({ chat_autonomy_mode: "auto_approve" })],
    });
    saveAgents(workspace);
    const { user, client, dialog } = await openSettings(workspace);

    await user.selectOptions(harness(dialog), "antigravity");
    expect(autonomy(dialog)).toHaveValue("approval_required");
    await user.selectOptions(harness(dialog), "codex");
    expect(autonomy(dialog)).toHaveValue("auto_approve");
    await user.selectOptions(availability(dialog), "Paused");
    await user.click(saveConfig(dialog));

    await waitFor(() =>
      expect(client.updateAgentConfig).toHaveBeenCalledExactlyOnceWith(
        "agent_ada",
        { availability: "paused", clear_host_id: false },
      ),
    );
    expect(workspace.state.agents[0]).toMatchObject({
      chat_autonomy_mode: "auto_approve",
    });
  });

  it("keeps the model chosen since the harness was changed elsewhere", async () => {
    const workspace = createFakeWorkspace({
      agents: [makeAgent({ model: "plain" })],
    });
    saveAgents(workspace);
    const { user, client, dialog } = await openSettings(workspace);

    await changeElsewhere(workspace, user, {
      status: "disabled",
      runtime: "antigravity",
      model: "newer",
    });
    await user.selectOptions(harness(dialog), "antigravity");
    await user.click(saveConfig(dialog));

    await waitFor(() =>
      expect(client.updateAgentConfig).toHaveBeenCalledExactlyOnceWith(
        "agent_ada",
        { runtime_kind: "antigravity", clear_host_id: false },
      ),
    );
    expect(workspace.state.agents[0]).toMatchObject({ model: "newer" });
  });

  it("allows picking a model when a background refresh already switched to the chosen harness", async () => {
    const workspace = createFakeWorkspace({
      agents: [makeAgent({ runtime: "codex" })],
    });
    workspace.client.listAgentModels.mockImplementation(async (agentId) => {
      const current = workspace.state.agents.find(({ id }) => id === agentId)!;
      return current.runtime === "antigravity"
        ? makeAgentModels(current, {
            models: [{ id: "gemini-pro", display_name: "Gemini Pro" }],
          })
        : makeAgentModels(current, {
            models: [{ id: "plain", display_name: "Plain" }],
          });
    });
    saveAgents(workspace);
    const { user, client, dialog } = await openSettings(workspace);
    await dialog.findByRole("option", { name: "Plain" });

    await changeElsewhere(workspace, user, {
      status: "disabled",
      runtime: "antigravity",
    });
    await dialog.findByRole("option", { name: "Gemini Pro" });

    await user.selectOptions(harness(dialog), "antigravity");

    const modelPicker = dialog.getByRole("combobox", { name: "Model" });
    expect(modelPicker).toBeEnabled();
    expect(dialog.getByRole("button", { name: "Refresh" })).toBeEnabled();
    expect(
      dialog.queryByText(
        "Save Harness changes first to discover models for the new harness.",
      ),
    ).not.toBeInTheDocument();

    await user.selectOptions(modelPicker, "Gemini Pro");
    await user.click(saveConfig(dialog));

    await waitFor(() =>
      expect(client.updateAgentConfig).toHaveBeenCalledExactlyOnceWith(
        "agent_ada",
        {
          runtime_kind: "antigravity",
          model: "gemini-pro",
          clear_host_id: false,
        },
      ),
    );
    expect(workspace.state.agents[0]).toMatchObject({
      runtime: "antigravity",
      model: "gemini-pro",
    });
  });

  it("drops the host change hint when a background refresh already moved the agent there", async () => {
    const workspace = createFakeWorkspace({
      hosts: [
        makeHost(),
        makeHost({ id: "host_lab", name: "Lab", kind: "remote" }),
      ],
    });
    const { user, dialog } = await openSettings(workspace);
    await dialog.findByRole("option", { name: /^Lab/ });
    const hostPicker = dialog.getByRole("combobox", { name: "Assigned Host" });
    const hint = /^Listed models reflect .* until you save the host change\.$/;

    await user.selectOptions(hostPicker, "host_lab");
    expect(dialog.getByText(hint)).toBeVisible();

    await changeElsewhere(workspace, user, {
      status: "disabled",
      host_id: "host_lab",
      host_name: "Lab",
    });

    expect(hostPicker).toHaveValue("host_lab");
    expect(dialog.queryByText(hint)).not.toBeInTheDocument();
  });

  it("closes without a request when nothing was changed", async () => {
    const workspace = createFakeWorkspace({
      agents: [makeAgent({ chat_autonomy_mode: "auto_approve" })],
    });
    const { client } = workspace;
    const { user, history } = renderApp("/agents?configure=agent_ada", client);
    await screen.findByRole("dialog", { name: "Agent Settings — Ada Builder" });
    const dialog = settingsDialog("Ada Builder");

    // Changes that were taken back are no changes.
    await user.selectOptions(availability(dialog), "Paused");
    await user.selectOptions(availability(dialog), "Active");
    await user.selectOptions(autonomy(dialog), "full_access");
    await user.selectOptions(autonomy(dialog), "auto_approve");
    await user.click(saveConfig(dialog));

    expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
    await waitFor(() => expect(currentUrl(history)).toBe("/agents"));
    expect(client.updateAgentConfig).not.toHaveBeenCalled();
  });

  it("keeps the changes when saving fails", async () => {
    const workspace = createFakeWorkspace();
    workspace.client.updateAgentConfig.mockRejectedValue(
      apiError(409, "The agent has a running ticket."),
    );
    const { user, dialog } = await openSettings(workspace);
    await user.selectOptions(availability(dialog), "Disabled");

    await user.click(dialog.getByRole("button", { name: "Save Config" }));

    expect(
      await dialog.findByText("The agent has a running ticket."),
    ).toBeVisible();
    expect(availability(dialog)).toHaveValue("disabled");
  });

  it("discards the changes on Cancel", async () => {
    const { user, client, dialog } = await openSettings(createFakeWorkspace());
    await user.selectOptions(availability(dialog), "Disabled");

    await user.click(dialog.getByRole("button", { name: "Cancel" }));

    expect(client.updateAgentConfig).not.toHaveBeenCalled();
    await user.click(
      within(await findAgent()).getByRole("button", { name: "Configure" }),
    );
    expect(availability(settingsDialog("Ada Builder"))).toHaveValue("active");
  });

  it("opens from a link, which it leaves when closed", async () => {
    const { client } = createFakeWorkspace();
    const { user, history } = renderApp("/agents?configure=agent_ada", client);
    await screen.findByRole("dialog", { name: "Agent Settings — Ada Builder" });

    await user.click(
      settingsDialog("Ada Builder").getByRole("button", { name: "Cancel" }),
    );

    await waitFor(() => expect(currentUrl(history)).toBe("/agents"));
    expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
  });
});

describe("the roster", () => {
  it("groups agents by team", async () => {
    const { client } = createFakeWorkspace({
      teams: [makeTeam(), makeTeam({ id: "team_ops", name: "Ops", key: "OPS" })],
      agents: [
        makeAgent(),
        makeAgent({
          id: "agent_oz",
          name: "Oz",
          team_id: "team_ops",
          team_name: "Ops",
        }),
      ],
    });
    renderApp("/agents", client);

    const ops = within(await screen.findByRole("region", { name: "Team Ops" }));
    expect(ops.getByRole("article", { name: "Agent Oz" })).toBeVisible();
    expect(
      ops.queryByRole("article", { name: "Agent Ada Builder" }),
    ).not.toBeInTheDocument();
  });

  it("explains a page it could not load, and can try again", async () => {
    const { client } = createFakeWorkspace();
    client.listAgentsAndTeams.mockRejectedValueOnce(
      apiError(401, "No session."),
    );
    const { user } = renderApp("/agents", client);
    expect(
      await screen.findByText(
        "Owner sign-in is required to view Agents & Teams.",
      ),
    ).toBeVisible();

    await user.click(screen.getByRole("button", { name: "Retry" }));

    expect(await findAgent()).toBeVisible();
  });
});
