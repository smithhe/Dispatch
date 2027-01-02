import {
  act,
  fireEvent,
  screen,
  waitFor,
  within,
} from "@testing-library/react";
import { createBrowserHistory } from "@tanstack/react-router";
import { describe, expect, it, vi } from "vitest";
import type { DispatchApiClient } from "../api/client";
import {
  apiError,
  createDeferred,
  createFakeWorkspace,
  makeAgent,
  makeInboxCard,
  makeTicket,
  NOW,
  toAgentSummary,
  type FakeWorkspace,
} from "../test/fakeClient";
import {
  currentUrl,
  renderApp,
  renderWithClient,
} from "../test/renderWithClient";
import type {
  OwnerTicketDetailResponse,
  OwnerTicketSummary,
  UpdateTicketRequest,
} from "../types";
import { TicketDetailPane } from "./TicketDetailPane";

const AGENTS = [
  makeAgent(),
  makeAgent({ id: "agent_lin", name: "Lin Reviewer", role: "Reviewer" }),
];

type Question = OwnerTicketDetailResponse["pending_questions"][number];

function makeQuestion(overrides: Partial<Question> = {}): Question {
  return {
    id: "q_format",
    question: "Which format?",
    options: ["CSV", "Parquet"],
    status: "pending",
    decision_card_id: "card_format",
    created_at: NOW,
    ...overrides,
  };
}

/** A workspace that saves tickets the way the server does. */
function createWorkspace(
  tickets: OwnerTicketSummary[] = [makeTicket()],
  stubs: Partial<DispatchApiClient> = {},
): FakeWorkspace {
  const workspace = createFakeWorkspace({ tickets }, stubs);
  if (!stubs.updateTicket) {
    workspace.client.updateTicket.mockImplementation(async (ticketId, body) =>
      saveTicket(workspace, ticketId, body),
    );
  }
  return workspace;
}

function saveTicket(
  { state }: FakeWorkspace,
  ticketId: string,
  body: UpdateTicketRequest,
): OwnerTicketSummary {
  const current = state.tickets.find(({ id }) => id === ticketId)!;
  const saved: OwnerTicketSummary = {
    ...current,
    title: body.title ?? current.title,
    description: body.description ?? current.description,
    assigned_agent_id: body.clear_assigned_agent
      ? undefined
      : (body.assigned_agent_id ?? current.assigned_agent_id),
  };
  state.tickets = state.tickets.map((ticket) =>
    ticket.id === ticketId ? saved : ticket,
  );
  return saved;
}

function setup(workspace: FakeWorkspace, ticketId = "tkt_export") {
  const onClose = vi.fn();
  const onSelectTicket = vi.fn();
  const onRequestStageChange = vi.fn();
  const pane = (shownId: string) => (
    <TicketDetailPane
      ticketId={shownId}
      agents={AGENTS.map(toAgentSummary)}
      onClose={onClose}
      onSelectTicket={onSelectTicket}
      onRequestStageChange={onRequestStageChange}
      onRequestStop={vi.fn()}
    />
  );
  const view = renderWithClient(pane(ticketId), workspace.client);
  return {
    ...view,
    onClose,
    onSelectTicket,
    onRequestStageChange,
    show: (shownId: string) => view.rerender(pane(shownId)),
  };
}

/** Waits for the ticket's own title: the field is there a moment before it is filled. */
async function findTitle() {
  const field = await screen.findByRole("textbox", { name: "Title" });
  await waitFor(() => expect(field).not.toHaveValue(""));
  return field;
}
const title = () => screen.getByRole("textbox", { name: "Title" });
const description = () => screen.getByRole("textbox", { name: "Description" });
const assignee = () => screen.getByRole("combobox", { name: "Assigned Agent" });
const saveButton = () => screen.getByRole("button", { name: "Save Changes" });

describe("editing a ticket", () => {
  it("saves the title, description, and assignee", async () => {
    const workspace = createWorkspace();
    const { user, unmount } = setup(workspace);
    await user.clear(await findTitle());
    await user.type(title(), "  Export nightly ");
    await user.clear(description());
    await user.type(description(), "As Parquet.");
    await user.selectOptions(assignee(), "agent_lin");
    expect(screen.getByText("Unsaved changes")).toBeVisible();

    await user.click(saveButton());

    expect(await screen.findByText("Saved changes.")).toBeVisible();
    expect(workspace.client.updateTicket).toHaveBeenCalledExactlyOnceWith(
      "tkt_export",
      {
        title: "Export nightly",
        description: "As Parquet.",
        assigned_agent_id: "agent_lin",
        clear_assigned_agent: false,
      },
    );
    expect(title()).toHaveValue("Export nightly");

    // Opened again later, it shows what the server kept.
    unmount();
    setup(workspace);
    expect(await findTitle()).toHaveValue("Export nightly");
    expect(description()).toHaveValue("As Parquet.");
    expect(assignee()).toHaveValue("agent_lin");
  });

  it("unassigns the agent", async () => {
    const workspace = createWorkspace([
      makeTicket({ assigned_agent_id: "agent_ada" }),
    ]);
    const { user } = setup(workspace);
    await findTitle();
    expect(assignee()).toHaveValue("agent_ada");

    await user.selectOptions(assignee(), "Unassigned");
    await user.click(saveButton());

    await screen.findByText("Saved changes.");
    expect(workspace.client.updateTicket).toHaveBeenCalledWith(
      "tkt_export",
      expect.objectContaining({
        assigned_agent_id: undefined,
        clear_assigned_agent: true,
      }),
    );
    expect(assignee()).toHaveValue("");
  });

  it.each(["", "   "])("does not save the title %j", async (value) => {
    const workspace = createWorkspace();
    const { user } = setup(workspace);
    await user.clear(await findTitle());
    if (value) await user.type(title(), value);
    await user.type(description(), " More.");

    await user.click(saveButton());

    expect(screen.getByRole("alert")).toHaveTextContent(
      "Title must not be empty.",
    );
    expect(workspace.client.updateTicket).not.toHaveBeenCalled();
    expect(description()).toHaveValue("Write a nightly export. More.");
  });

  it("keeps the draft when saving fails, and can retry", async () => {
    const workspace = createWorkspace();
    workspace.client.updateTicket.mockRejectedValueOnce(
      apiError(409, "Someone else is editing."),
    );
    const { user } = setup(workspace);
    await user.clear(await findTitle());
    await user.type(title(), "Export nightly");
    await user.selectOptions(assignee(), "agent_lin");

    await user.click(saveButton());

    expect(await screen.findByRole("alert")).toHaveTextContent(
      "Someone else is editing.",
    );
    expect(title()).toHaveValue("Export nightly");
    expect(assignee()).toHaveValue("agent_lin");
    expect(screen.getByText("Unsaved changes")).toBeVisible();

    await user.click(saveButton());
    expect(await screen.findByText("Saved changes.")).toBeVisible();
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
  });

  it("keeps what is typed while an earlier save is under way", async () => {
    const workspace = createWorkspace();
    const save = createDeferred<OwnerTicketSummary>();
    workspace.client.updateTicket.mockReturnValueOnce(save.promise);
    const { user } = setup(workspace);
    await user.clear(await findTitle());
    await user.type(title(), "First title");
    await user.click(saveButton());
    expect(screen.getByRole("button", { name: "Saving..." })).toBeDisabled();

    await user.type(title(), " and more");
    await act(async () =>
      save.resolve(saveTicket(workspace, "tkt_export", { title: "First title" })),
    );

    expect(
      await screen.findByText("Saved previous changes — unsaved edits remain."),
    ).toBeVisible();
    expect(title()).toHaveValue("First title and more");

    await user.click(saveButton());
    await screen.findByText("Saved changes.");
    expect(workspace.client.updateTicket).toHaveBeenLastCalledWith(
      "tkt_export",
      expect.objectContaining({ title: "First title and more" }),
    );
  });

  it("does not put a late save into the ticket opened since", async () => {
    const workspace = createWorkspace([
      makeTicket(),
      makeTicket({
        id: "tkt_import",
        title: "Build the import job",
        description: "Read the export back.",
      }),
    ]);
    const save = createDeferred<OwnerTicketSummary>();
    workspace.client.updateTicket.mockReturnValueOnce(save.promise);
    const { user, show } = setup(workspace);
    await user.clear(await findTitle());
    await user.type(title(), "Export nightly");
    await user.click(saveButton());

    show("tkt_import");
    await waitFor(() => expect(title()).toHaveValue("Build the import job"));
    await user.type(title(), " soon");
    await act(async () =>
      save.resolve(
        saveTicket(workspace, "tkt_export", { title: "Export nightly" }),
      ),
    );

    expect(title()).toHaveValue("Build the import job soon");
    expect(description()).toHaveValue("Read the export back.");
    expect(screen.getByText("Unsaved changes")).toBeVisible();
    expect(screen.queryByText("Saved changes.")).not.toBeInTheDocument();

    show("tkt_export");
    await waitFor(() => expect(title()).toHaveValue("Export nightly"));
  });

  it("brings back a draft whose save failed while another ticket was open", async () => {
    const workspace = createWorkspace([
      makeTicket(),
      makeTicket({ id: "tkt_import", title: "Build the import job" }),
    ]);
    const save = createDeferred<OwnerTicketSummary>();
    workspace.client.updateTicket.mockReturnValueOnce(save.promise);
    const { user, show } = setup(workspace);
    await user.clear(await findTitle());
    await user.type(title(), "Export nightly");
    await user.click(saveButton());
    show("tkt_import");
    await waitFor(() => expect(title()).toHaveValue("Build the import job"));

    await act(async () => save.reject(apiError(503, "The store is offline.")));
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();

    show("tkt_export");
    await waitFor(() => expect(title()).toHaveValue("Export nightly"));
    expect(screen.getByRole("alert")).toHaveTextContent("The store is offline.");
  });
});

describe("answering a question", () => {
  /** A ticket with one question, which an accepted answer settles. */
  function createQuestion(question = makeQuestion()) {
    const workspace = createWorkspace();
    workspace.state.ticketDetails.tkt_export = { pending_questions: [question] };
    const settle = () => {
      workspace.state.ticketDetails = {};
      return {
        card: makeInboxCard({ id: "card_format", status: "resolved" }),
        answered_questions: 1,
        ticket_unblocked: true,
      };
    };
    return { workspace, settle };
  }
  const submit = () => screen.getByRole("button", { name: "Submit Answer" });

  it("submits the chosen option with a note, then clears the question", async () => {
    const { workspace, settle } = createQuestion();
    workspace.client.resolveInboxCard.mockImplementation(async () => settle());
    const { user } = setup(workspace);
    const options = await screen.findByRole("radiogroup", {
      name: "Answer options for Which format?",
    });

    await user.click(within(options).getByRole("radio", { name: "Parquet" }));
    expect(within(options).getByRole("radio", { name: "Parquet" })).toBeChecked();
    expect(within(options).getByRole("radio", { name: "CSV" })).not.toBeChecked();
    await user.type(
      screen.getByRole("textbox", { name: "Note for Which format?" }),
      " Compressed ",
    );
    await user.click(submit());

    await waitFor(() =>
      expect(screen.queryByText("Which format?")).not.toBeInTheDocument(),
    );
    expect(workspace.client.resolveInboxCard).toHaveBeenCalledExactlyOnceWith(
      "card_format",
      {
        action: "choose_alternative",
        selected_option: "Parquet",
        note: "Compressed",
      },
    );
  });

  it("submits an answer in the owner's own words", async () => {
    const { workspace, settle } = createQuestion();
    workspace.client.resolveInboxCard.mockImplementation(async () => settle());
    const { user } = setup(workspace);

    await user.click(
      await screen.findByRole("radio", { name: "Custom answer..." }),
    );
    expect(submit()).toBeDisabled();
    await user.type(
      screen.getByRole("textbox", { name: "Custom answer for Which format?" }),
      "Plain text",
    );
    await user.click(submit());

    await waitFor(() =>
      expect(screen.queryByText("Which format?")).not.toBeInTheDocument(),
    );
    expect(workspace.client.resolveInboxCard).toHaveBeenCalledExactlyOnceWith(
      "card_format",
      { action: "accept", selected_option: undefined, note: "Plain text" },
    );
  });

  it.each([
    ["while composing", { isComposing: true }],
    ["as Safari reports the end of a composition", { keyCode: 229 }],
  ])("does not submit on an input method's Enter, %s", async (_when, press) => {
    const { workspace, settle } = createQuestion();
    workspace.client.resolveInboxCard.mockImplementation(async () => settle());
    const { user } = setup(workspace);
    await user.click(
      await screen.findByRole("radio", { name: "Custom answer..." }),
    );
    const answer = screen.getByRole("textbox", {
      name: "Custom answer for Which format?",
    });
    await user.type(answer, "にほんご");

    fireEvent.keyDown(answer, { key: "Enter", ...press });
    // A submission would start a moment after the key press.
    await act(() => new Promise((resolve) => setTimeout(resolve, 0)));
    expect(workspace.client.resolveInboxCard).not.toHaveBeenCalled();
    expect(answer).toHaveValue("にほんご");

    await user.type(answer, "{Enter}");
    await waitFor(() =>
      expect(
        workspace.client.resolveInboxCard,
      ).toHaveBeenCalledExactlyOnceWith(
        "card_format",
        expect.objectContaining({ note: "にほんご" }),
      ),
    );
  });

  it("keeps the answer when submitting fails", async () => {
    const { workspace } = createQuestion();
    const answer =
      createDeferred<Awaited<ReturnType<DispatchApiClient["resolveInboxCard"]>>>();
    workspace.client.resolveInboxCard.mockReturnValue(answer.promise);
    const { user } = setup(workspace);
    await user.click(await screen.findByRole("radio", { name: "CSV" }));
    await user.type(
      screen.getByRole("textbox", { name: "Note for Which format?" }),
      "With a header",
    );

    await user.click(submit());
    expect(screen.getByRole("button", { name: "Submitting..." })).toBeDisabled();
    await act(async () =>
      answer.reject(apiError(409, "The card was already resolved.")),
    );

    expect(await screen.findByRole("alert")).toHaveTextContent(
      "The card was already resolved.",
    );
    expect(screen.getByRole("radio", { name: "CSV" })).toBeChecked();
    expect(
      screen.getByRole("textbox", { name: "Note for Which format?" }),
    ).toHaveValue("With a header");
    expect(submit()).toBeEnabled();
  });

  it("shows an answered question without asking again", async () => {
    const { workspace } = createQuestion(
      makeQuestion({ status: "answered", answer: "CSV, with a header" }),
    );
    setup(workspace);

    expect(await screen.findByText("CSV, with a header")).toBeVisible();
    expect(screen.queryByRole("radiogroup")).not.toBeInTheDocument();
  });
});

describe("the pane", () => {
  it("asks its parent to change the stage", async () => {
    const workspace = createWorkspace();
    const { user, onRequestStageChange } = setup(workspace);
    await findTitle();

    await user.selectOptions(
      screen.getByRole("combobox", { name: "Stage" }),
      "In Review",
    );

    expect(onRequestStageChange).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({ id: "tkt_export", stage: "ready" }),
      "in_review",
    );
  });

  it("opens a sub-ticket", async () => {
    const workspace = createWorkspace();
    workspace.state.ticketDetails.tkt_export = {
      child_tickets: [makeTicket({ id: "tkt_child", title: "Write the schema" })],
    };
    const { user, onSelectTicket } = setup(workspace);

    await user.click(
      await screen.findByRole("button", { name: /Write the schema/ }),
    );

    expect(onSelectTicket).toHaveBeenCalledExactlyOnceWith("tkt_child");
  });

  it("offers to load a ticket again", async () => {
    const workspace = createWorkspace();
    workspace.client.getTicketDetail.mockRejectedValueOnce(
      apiError(503, "The store is offline."),
    );
    const { user } = setup(workspace);
    expect(await screen.findByRole("alert")).toHaveTextContent(
      "Unable to load ticket details.",
    );

    await user.click(screen.getByRole("button", { name: "Retry" }));

    expect(await findTitle()).toHaveValue("Build the export job");
  });

  it("closes from its button and with Escape", async () => {
    const { user, onClose } = setup(createWorkspace());
    await findTitle();

    await user.click(screen.getByRole("button", { name: "Close" }));
    await user.keyboard("{Escape}");

    expect(onClose).toHaveBeenCalledTimes(2);
  });
});

describe("leaving with unsaved changes", () => {
  type View = ReturnType<typeof setup>;
  const question = () =>
    screen.queryByRole("dialog", { name: "Discard unsaved changes?" });
  const keepEditing = () => screen.getByRole("button", { name: "Keep Editing" });
  const discard = () => screen.getByRole("button", { name: "Discard" });

  function createFamily() {
    const workspace = createWorkspace();
    workspace.state.ticketDetails.tkt_export = {
      child_tickets: [makeTicket({ id: "tkt_child", title: "Write the schema" })],
    };
    return workspace;
  }

  const ways: [
    string,
    (view: View) => Promise<void>,
    (view: View) => ReturnType<typeof vi.fn>,
  ][] = [
    [
      "the Close button",
      ({ user }) => user.click(screen.getByRole("button", { name: "Close" })),
      ({ onClose }) => onClose,
    ],
    ["Escape", ({ user }) => user.keyboard("{Escape}"), ({ onClose }) => onClose],
    [
      "a sub-ticket",
      ({ user }) =>
        user.click(screen.getByRole("button", { name: /Write the schema/ })),
      ({ onSelectTicket }) => onSelectTicket,
    ],
  ];

  it.each(ways)("asks first, through %s", async (_way, leave, leaving) => {
    const view = setup(createFamily());
    const { user } = view;
    await user.type(await findTitle(), " nightly");
    await user.type(description(), " As Parquet.");

    await leave(view);
    expect(question()).toBeVisible();
    expect(keepEditing()).toHaveFocus();
    await user.click(keepEditing());

    expect(question()).not.toBeInTheDocument();
    expect(leaving(view)).not.toHaveBeenCalled();
    expect(title()).toHaveValue("Build the export job nightly");
    expect(description()).toHaveValue("Write a nightly export. As Parquet.");

    await leave(view);
    await user.click(discard());

    expect(question()).not.toBeInTheDocument();
    expect(leaving(view)).toHaveBeenCalledOnce();
    expect(title()).toHaveValue("Build the export job");
    expect(description()).toHaveValue("Write a nightly export.");
  });

  it.each(ways)("leaves a clean ticket at once, through %s", async (_way, leave, leaving) => {
    const view = setup(createFamily());
    // An edit that was taken back is no edit.
    await view.user.type(await findTitle(), "!{Backspace}");
    await view.user.selectOptions(assignee(), "agent_lin");
    await view.user.selectOptions(assignee(), "Unassigned");
    expect(screen.queryByText("Unsaved changes")).not.toBeInTheDocument();

    await leave(view);

    expect(question()).not.toBeInTheDocument();
    expect(leaving(view)).toHaveBeenCalledOnce();
  });

  it("takes Escape in the question as Keep Editing", async () => {
    const { user, onClose } = setup(createWorkspace());
    await user.selectOptions((await findTitle()) && assignee(), "agent_lin");
    await user.keyboard("{Escape}");
    expect(question()).toBeVisible();

    await user.keyboard("{Escape}");

    expect(question()).not.toBeInTheDocument();
    expect(onClose).not.toHaveBeenCalled();
    expect(assignee()).toHaveValue("agent_lin");
  });

  it("takes a click beside the question as Keep Editing", async () => {
    const { user, onClose } = setup(createWorkspace());
    await user.type(await findTitle(), " nightly");
    await user.click(screen.getByRole("button", { name: "Close" }));
    expect(question()).toHaveAccessibleDescription(
      /^Your edits to \S+ have not been saved\.$/,
    );

    await user.click(question()!);

    expect(question()).not.toBeInTheDocument();
    expect(onClose).not.toHaveBeenCalled();
    expect(title()).toHaveValue("Build the export job nightly");
  });

  it("leaves only once, however often Discard is pressed", async () => {
    const { user, onClose } = setup(createWorkspace());
    await user.type(await findTitle(), " nightly");
    await user.click(screen.getByRole("button", { name: "Close" }));

    // Both clicks arrive before the page is drawn again.
    const button = discard();
    act(() => {
      button.click();
      button.click();
    });

    expect(onClose).toHaveBeenCalledOnce();
  });

  it("does not ask once the changes are saved", async () => {
    const { user, onClose } = setup(createWorkspace());
    await user.type(await findTitle(), " nightly");
    await user.click(saveButton());
    await screen.findByText("Saved changes.");

    await user.click(screen.getByRole("button", { name: "Close" }));

    expect(question()).not.toBeInTheDocument();
    expect(onClose).toHaveBeenCalledOnce();
  });

  it("does not ask about changes that are being saved", async () => {
    const workspace = createWorkspace();
    workspace.client.updateTicket.mockReturnValueOnce(
      createDeferred<OwnerTicketSummary>().promise,
    );
    const { user, onClose } = setup(workspace);
    await user.type(await findTitle(), " nightly");
    await user.click(saveButton());

    await user.click(screen.getByRole("button", { name: "Close" }));

    expect(question()).not.toBeInTheDocument();
    expect(onClose).toHaveBeenCalledOnce();
  });

  it("asks about what was typed after saving", async () => {
    const workspace = createWorkspace();
    workspace.client.updateTicket.mockReturnValueOnce(
      createDeferred<OwnerTicketSummary>().promise,
    );
    const { user, onClose } = setup(workspace);
    await user.type(await findTitle(), " nightly");
    await user.click(saveButton());
    await user.type(title(), " again");

    await user.click(screen.getByRole("button", { name: "Close" }));

    expect(question()).toBeVisible();
    expect(onClose).not.toHaveBeenCalled();
  });

  it("holds navigation the pane did not start", async () => {
    const workspace = createWorkspace([
      makeTicket(),
      makeTicket({ id: "tkt_import", title: "Build the import job" }),
    ]);
    const { user, history } = renderApp(
      "/board?ticket=tkt_export",
      workspace.client,
    );
    await user.type(await findTitle(), " nightly");

    act(() => history.push("/board?ticket=tkt_import"));
    await user.click(await screen.findByRole("button", { name: "Keep Editing" }));
    expect(currentUrl(history)).toBe("/board?ticket=tkt_export");
    expect(title()).toHaveValue("Build the export job nightly");

    act(() => history.push("/dashboard"));
    await user.click(await screen.findByRole("button", { name: "Keep Editing" }));
    expect(currentUrl(history)).toBe("/board?ticket=tkt_export");

    // What keeps the ticket open loses nothing.
    act(() => history.push("/board?ticket=tkt_export&kind=code"));
    await waitFor(() => expect(currentUrl(history)).toContain("kind=code"));
    expect(question()).not.toBeInTheDocument();
    expect(title()).toHaveValue("Build the export job nightly");

    act(() => history.push("/board?ticket=tkt_import"));
    await user.click(await screen.findByRole("button", { name: "Discard" }));
    await waitFor(() => expect(title()).toHaveValue("Build the import job"));
    expect(currentUrl(history)).toBe("/board?ticket=tkt_import");
    expect(workspace.client.updateTicket).not.toHaveBeenCalled();
  });

  it("holds the browser's Back button", async () => {
    window.history.replaceState(null, "", "/dashboard");
    const history = createBrowserHistory();
    try {
      const { user } = renderApp(
        "/dashboard",
        createWorkspace().client,
        history,
      );
      act(() => history.push("/board?ticket=tkt_export"));
      await user.type(await findTitle(), " nightly");

      act(() => history.back());
      await user.click(
        await screen.findByRole("button", { name: "Keep Editing" }),
      );
      await waitFor(() =>
        expect(window.location.search).toBe("?ticket=tkt_export"),
      );
      expect(title()).toHaveValue("Build the export job nightly");

      act(() => history.back());
      await user.click(await screen.findByRole("button", { name: "Discard" }));
      await waitFor(() => expect(currentUrl(history)).toBe("/dashboard"));
      expect(window.location.pathname).toBe("/dashboard");
      expect(
        screen.queryByRole("textbox", { name: "Title" }),
      ).not.toBeInTheDocument();
    } finally {
      history.destroy();
      window.history.replaceState(null, "", "/");
    }
  });

  /** Starts a navigation away from edits. Resolves to whether the pane blocked it. */
  async function navigateAway(view: View): Promise<boolean> {
    const block = vi.spyOn(view.history, "block");
    await view.user.type(await findTitle(), " nightly");
    const [{ blockerFn }] = block.mock.lastCall!;
    const { location } = view.history;
    const blocked = blockerFn({
      currentLocation: location,
      nextLocation: { ...location, pathname: "/elsewhere", href: "/elsewhere" },
      action: "PUSH",
    });
    await waitFor(() => expect(question()).toBeVisible());
    return blocked;
  }

  it.each<[string, (view: View) => void]>([
    ["another ticket is shown", ({ show }) => show("tkt_import")],
    ["the pane is gone", ({ unmount }) => unmount()],
  ])("stops asking, and blocks what it held, once %s", async (_when, happen) => {
    const view = setup(
      createWorkspace([
        makeTicket(),
        makeTicket({ id: "tkt_import", title: "Build the import job" }),
      ]),
    );
    const answer = vi.fn();
    void navigateAway(view).then(answer);
    await waitFor(() => expect(question()).toBeVisible());
    expect(answer).not.toHaveBeenCalled();

    happen(view);

    await waitFor(() => expect(answer).toHaveBeenCalledExactlyOnceWith(true));
    expect(question()).not.toBeInTheDocument();
  });

  it("asks nothing about the next ticket, which has no edits", async () => {
    const view = setup(
      createWorkspace([
        makeTicket(),
        makeTicket({ id: "tkt_import", title: "Build the import job" }),
      ]),
    );
    await view.user.type(await findTitle(), " nightly");
    await view.user.click(screen.getByRole("button", { name: "Close" }));
    expect(question()).toBeVisible();

    view.show("tkt_import");

    expect(question()).not.toBeInTheDocument();
    await waitFor(() => expect(title()).toHaveValue("Build the import job"));
    expect(view.onClose).not.toHaveBeenCalled();
    await view.user.click(screen.getByRole("button", { name: "Close" }));
    expect(view.onClose).toHaveBeenCalledOnce();
  });
});
