import { act, screen, waitFor, within } from "@testing-library/react";
import { beforeEach, describe, expect, it } from "vitest";
import {
  apiError,
  createDeferred,
  createFakeWorkspace,
  makeAgent,
  makeAgentModels,
  makeHost,
  ORG_ID,
  type FakeWorkspace,
} from "../test/fakeClient";
import { currentUrl, renderApp } from "../test/renderWithClient";
import type { HostItem, ModelPolicyResponse } from "../types";

// Workspace preferences are kept in the browser.
beforeEach(() => window.localStorage.clear());

describe("tabs", () => {
  it.each([
    ["", "General", "region", "Workspace Preferences"],
    ["?tab=general", "General", "region", "Workspace Preferences"],
    ["?tab=hosts", "Hosts", "article", "Host Local Host"],
    ["?tab=providers", "Hosts", "article", "Host Local Host"],
    ["?tab=models", "Models", "region", "Codex model policy"],
    ["?tab=linear", "Linear Sync", "region", "Per-Linear-Team 6-Stage Mappings"],
    ["?tab=system", "System & Auth", "region", "OIDC and Auth Status"],
    ["?tab=billing", "General", "region", "Workspace Preferences"],
  ])("opens /settings%s on %s", async (search, tab, role, content) => {
    renderApp(`/settings${search}`, createFakeWorkspace().client);

    expect(await screen.findByRole(role, { name: content })).toBeVisible();
    // A tab's count is part of its name.
    expect(screen.getByRole("tab", { selected: true })).toHaveAccessibleName(
      expect.stringContaining(tab),
    );
  });

  it("puts the chosen tab in the URL", async () => {
    const { client } = createFakeWorkspace();
    const { user, history } = renderApp("/settings", client);

    await user.click(await screen.findByRole("tab", { name: /^Models/ }));
    await waitFor(() => expect(currentUrl(history)).toBe("/settings?tab=models"));
    expect(
      await screen.findByRole("region", { name: "Codex model policy" }),
    ).toBeVisible();

    await user.click(screen.getByRole("tab", { name: /^System/ }));
    await waitFor(() => expect(currentUrl(history)).toBe("/settings?tab=system"));
    expect(
      await screen.findByRole("region", { name: "OIDC and Auth Status" }),
    ).toBeVisible();
  });
});

describe("hosts", () => {
  const LAB = makeHost({
    id: "host_lab",
    name: "Lab",
    kind: "remote",
    hostname: "lab.example.com",
  });
  const findHost = async (name: string) =>
    within(await screen.findByRole("article", { name: `Host ${name}` }));

  function openHosts(hosts: HostItem[] = [makeHost(), LAB]) {
    const workspace = createFakeWorkspace({ hosts });
    return { ...renderApp("/settings?tab=hosts", workspace.client), ...workspace };
  }
  /** Saves a host the way the server does. */
  function saveHosts({ client, state }: Pick<FakeWorkspace, "client" | "state">) {
    client.updateHost.mockImplementation(async (hostId, body) => {
      const current = state.hosts.find(({ id }) => id === hostId)!;
      const saved: HostItem = {
        ...current,
        name: body.name ?? current.name,
        max_concurrent_runs: body.clear_max_concurrent_runs
          ? undefined
          : (body.max_concurrent_runs ?? current.max_concurrent_runs),
      };
      state.hosts = state.hosts.map((host) => (host.id === hostId ? saved : host));
      return saved;
    });
  }

  it("renames a host", async () => {
    const view = openHosts();
    saveHosts(view);
    const lab = await findHost("Lab");
    await view.user.click(lab.getByRole("button", { name: "Rename" }));
    const name = lab.getByRole("textbox", { name: "Rename host Lab" });
    await view.user.clear(name);
    await view.user.type(name, " Build Box ");

    await view.user.click(lab.getByRole("button", { name: "Save" }));

    expect(
      (await findHost("Build Box")).getByRole("button", { name: "Rename" }),
    ).toBeVisible();
    expect(view.client.updateHost).toHaveBeenCalledExactlyOnceWith("host_lab", {
      name: "Build Box",
    });
  });

  it("does not save an empty name", async () => {
    const { user, client } = openHosts();
    const lab = await findHost("Lab");
    await user.click(lab.getByRole("button", { name: "Rename" }));
    await user.clear(lab.getByRole("textbox", { name: "Rename host Lab" }));

    await user.click(lab.getByRole("button", { name: "Save" }));

    expect(lab.getByRole("alert")).toHaveTextContent(
      "Host name cannot be empty.",
    );
    expect(client.updateHost).not.toHaveBeenCalled();
  });

  it("keeps the new name when saving fails", async () => {
    const { user, client } = openHosts();
    client.updateHost.mockRejectedValue(apiError(409, "That name is taken."));
    const lab = await findHost("Lab");
    await user.click(lab.getByRole("button", { name: "Rename" }));
    const name = lab.getByRole("textbox", { name: "Rename host Lab" });
    await user.clear(name);
    await user.type(name, "Local Host");

    await user.click(lab.getByRole("button", { name: "Save" }));

    expect(await lab.findByRole("alert")).toHaveTextContent(
      "That name is taken.",
    );
    expect(name).toHaveValue("Local Host");
  });

  it("unlinks a host only once confirmed", async () => {
    const { user, client, state } = openHosts();
    client.unlinkHost.mockImplementation(async (host_id) => {
      state.hosts = state.hosts.filter(({ id }) => id !== host_id);
      return { host_id, unlinked: true };
    });
    const lab = await findHost("Lab");

    await user.click(lab.getByRole("button", { name: "Unlink / Revoke" }));
    const confirmation = lab.getByRole("region", {
      name: "Confirm unlink host",
    });
    expect(client.unlinkHost).not.toHaveBeenCalled();
    await user.click(
      within(confirmation).getByRole("button", { name: "Confirm Unlink" }),
    );

    await waitFor(() =>
      expect(
        screen.queryByRole("article", { name: "Host Lab" }),
      ).not.toBeInTheDocument(),
    );
    expect(client.unlinkHost).toHaveBeenCalledExactlyOnceWith("host_lab");
  });

  it("keeps the host when unlinking is cancelled", async () => {
    const { user, client } = openHosts();
    const lab = await findHost("Lab");

    await user.click(lab.getByRole("button", { name: "Unlink / Revoke" }));
    await user.click(lab.getByRole("button", { name: "Cancel" }));

    expect(
      lab.queryByRole("region", { name: "Confirm unlink host" }),
    ).not.toBeInTheDocument();
    expect(client.unlinkHost).not.toHaveBeenCalled();
  });

  it("does not offer to unlink the local host", async () => {
    openHosts();

    const local = await findHost("Local Host");

    expect(
      local.queryByRole("button", { name: /unlink/i }),
    ).not.toBeInTheDocument();
  });

  it("limits how many agents a host runs, then lifts the limit", async () => {
    const view = openHosts();
    saveHosts(view);
    const lab = await findHost("Lab");
    const limit = lab.getByRole("spinbutton", {
      name: "Max Concurrent Agents for Lab",
    });
    await view.user.type(limit, "99");
    await view.user.click(lab.getByRole("button", { name: "Save Limit" }));
    expect(lab.getByRole("alert")).toHaveTextContent(
      "Max concurrent agents must be between 1 and 64.",
    );
    expect(view.client.updateHost).not.toHaveBeenCalled();

    await view.user.clear(limit);
    await view.user.type(limit, "3");
    await view.user.click(lab.getByRole("button", { name: "Save Limit" }));
    expect(await lab.findByText("Limit: 3 concurrent")).toBeVisible();
    expect(view.client.updateHost).toHaveBeenLastCalledWith("host_lab", {
      max_concurrent_runs: 3,
    });

    await view.user.click(
      await lab.findByRole("button", { name: "Unlimited" }),
    );
    expect(await lab.findByText("Unlimited")).toBeVisible();
    expect(view.client.updateHost).toHaveBeenLastCalledWith("host_lab", {
      clear_max_concurrent_runs: true,
    });
  });

  it("leads to the agents that must sign in", async () => {
    const { client } = createFakeWorkspace({
      agents: [makeAgent({ harness_auth_status: "auth_required" })],
    });
    const { user, history } = renderApp("/settings?tab=hosts", client);

    await user.click(
      await (await findHost("Local Host")).findByRole("link", {
        name: "Configure Ada Builder",
      }),
    );

    await waitFor(() =>
      expect(currentUrl(history)).toBe("/agents?configure=agent_ada"),
    );
  });
});

describe("model policy", () => {
  const findPolicy = async (harness: string) =>
    within(
      await screen.findByRole("region", { name: `${harness} model policy` }),
    );

  /** Opens the tab with Codex restricted to one of its two models. */
  async function openPolicy() {
    const workspace = createFakeWorkspace({
      modelPolicies: [{ runtime_kind: "codex", allowed_models: ["deep"] }],
    });
    workspace.client.listAgentModels.mockResolvedValue(
      makeAgentModels(makeAgent(), {
        models: [
          { id: "deep", display_name: "Deep" },
          { id: "swift", display_name: "Swift" },
        ],
      }),
    );
    const view = renderApp("/settings?tab=models", workspace.client);
    const codex = await findPolicy("Codex");
    await codex.findByRole("group", { name: "Allowed Codex models" });
    return { ...view, ...workspace, codex };
  }
  /** Saves a policy the way the server does. */
  function savePolicies({ client, state }: Pick<FakeWorkspace, "client" | "state">) {
    client.updateModelPolicy.mockImplementation(async (body) => {
      state.modelPolicies = [
        ...state.modelPolicies.filter(
          ({ runtime_kind }) => runtime_kind !== body.runtime_kind,
        ),
        body,
      ];
      return { org_id: ORG_ID, policies: state.modelPolicies };
    });
  }
  type Policy = Awaited<ReturnType<typeof findPolicy>>;
  const model = (policy: Policy, name: string) =>
    policy.getByRole("checkbox", { name: new RegExp(`^${name}`) });
  const save = (policy: Policy) =>
    policy.getByRole("button", { name: "Save Policy" });

  it("saves the allowed models of one harness", async () => {
    const view = await openPolicy();
    savePolicies(view);
    const { codex, user, client } = view;
    expect(model(codex, "Deep")).toBeChecked();
    expect(model(codex, "Swift")).not.toBeChecked();
    expect(save(codex)).toBeDisabled();

    await user.click(model(codex, "Swift"));
    await user.click(save(codex));

    expect(await codex.findByText("Policy saved.")).toBeVisible();
    expect(client.updateModelPolicy).toHaveBeenCalledExactlyOnceWith(
      { runtime_kind: "codex", allowed_models: ["deep", "swift"] },
      { orgId: ORG_ID },
    );
    expect(codex.getByText("Restricted · 2 allowed")).toBeVisible();
    expect(
      (await findPolicy("Antigravity")).getByText(
        "Unrestricted — all models allowed",
      ),
    ).toBeVisible();
  });

  it("allows every model again", async () => {
    const view = await openPolicy();
    savePolicies(view);

    await view.user.click(
      view.codex.getByRole("button", { name: "Reset to Unrestricted" }),
    );

    expect(
      await view.codex.findByText("Unrestricted — all models allowed"),
    ).toBeVisible();
    expect(view.client.updateModelPolicy).toHaveBeenCalledExactlyOnceWith(
      { runtime_kind: "codex", allowed_models: [] },
      { orgId: ORG_ID },
    );
  });

  it("keeps the selection when saving fails, and can retry", async () => {
    const view = await openPolicy();
    const { codex, user, client } = view;
    const saved = createDeferred<ModelPolicyResponse>();
    client.updateModelPolicy.mockReturnValue(saved.promise);
    await user.click(model(codex, "Deep"));
    await user.click(model(codex, "Swift"));

    await user.click(save(codex));
    expect(codex.getByRole("button", { name: "Saving…" })).toBeDisabled();
    await act(async () =>
      saved.reject(apiError(422, "An agent is pinned to Deep.")),
    );

    expect(await codex.findByRole("alert")).toHaveTextContent(
      "An agent is pinned to Deep.",
    );
    expect(model(codex, "Deep")).not.toBeChecked();
    expect(model(codex, "Swift")).toBeChecked();

    savePolicies(view);
    await user.click(save(codex));
    expect(await codex.findByText("Policy saved.")).toBeVisible();
    expect(codex.queryByRole("alert")).not.toBeInTheDocument();
  });

  it("allows a model that the host does not list", async () => {
    const view = await openPolicy();
    savePolicies(view);
    const { codex, user, client } = view;
    await user.click(codex.getByText("Add custom model or variant rule"));
    await user.type(
      codex.getByRole("textbox", { name: "Codex model IDs" }),
      "preview-1, preview-2{Enter}",
    );
    await user.click(codex.getByRole("button", { name: "Remove preview-1" }));

    await user.click(save(codex));

    await codex.findByText("Policy saved.");
    expect(client.updateModelPolicy).toHaveBeenCalledExactlyOnceWith(
      { runtime_kind: "codex", allowed_models: ["deep", "preview-2"] },
      { orgId: ORG_ID },
    );
  });

  it("asks a signed-out owner to sign in, and can try again", async () => {
    const { client } = createFakeWorkspace();
    client.getModelPolicy.mockRejectedValueOnce(apiError(401, "No session."));
    const { user } = renderApp("/settings?tab=models", client);
    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent("Sign in again to manage model policy.");

    await user.click(within(alert).getByRole("button", { name: "Retry" }));

    expect(
      await screen.findByRole("region", { name: "Codex model policy" }),
    ).toBeVisible();
  });
});

describe("workspace preferences", () => {
  it("keeps the agent roles the owner adds", async () => {
    const { client } = createFakeWorkspace();
    const { user, unmount } = renderApp("/settings", client);
    const roles = () =>
      within(screen.getByRole("list", { name: "Configured agent roles" }));
    const newRole = await screen.findByRole("textbox", {
      name: "Add agent role",
    });
    await user.type(newRole, "engineer{Enter}");
    expect(screen.getByRole("alert")).toHaveTextContent(
      '"engineer" is already in the role list.',
    );

    await user.clear(newRole);
    await user.type(newRole, "Writer{Enter}");
    expect(
      roles().getByRole("button", { name: "Remove role Writer" }),
    ).toBeVisible();

    unmount();
    renderApp("/settings", client);
    await screen.findByRole("list", { name: "Configured agent roles" });
    expect(
      roles().getByRole("button", { name: "Remove role Writer" }),
    ).toBeVisible();
  });
});
