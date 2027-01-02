import { act, screen, waitFor, within } from "@testing-library/react";
import { beforeEach, describe, expect, it } from "vitest";
import {
  apiError,
  createDeferred,
  createFakeWorkspace,
  makeTicket,
  type FakeWorkspace,
} from "../test/fakeClient";
import { currentUrl, renderApp } from "../test/renderWithClient";
import type {
  OwnerTicketSummary,
  TicketStage,
  TransitionTicketStageRequest,
} from "../types";

beforeEach(() => window.localStorage.clear());

const column = (name: string) =>
  screen.getByRole("region", { name: `${name} column` });
const findCard = (title: string) =>
  screen.findByRole("article", { name: `Ticket ${title}` });
const cardIn = (columnName: string, title: string) =>
  within(column(columnName)).queryByRole("article", { name: `Ticket ${title}` });
const stageOf = (title: string) =>
  screen.getByRole("combobox", { name: `Move stage for ${title}` });

/** Moves a ticket the way the server does. */
function moveTicket(
  { state }: FakeWorkspace,
  ticketId: string,
  { target_stage, blocker }: TransitionTicketStageRequest,
): OwnerTicketSummary {
  const current = state.tickets.find(({ id }) => id === ticketId)!;
  const moved: OwnerTicketSummary = {
    ...current,
    stage: target_stage ?? current.stage,
    blocker: blocker
      ? { ...blocker, prior_stage: current.stage as TicketStage }
      : undefined,
  };
  state.tickets = state.tickets.map((ticket) =>
    ticket.id === ticketId ? moved : ticket,
  );
  return moved;
}

describe("moving a ticket", () => {
  const TITLE = "Build the export job";

  it("moves the card and keeps it there after a reload", async () => {
    const workspace = createFakeWorkspace();
    workspace.client.transitionTicketStage.mockImplementation(
      async (ticketId, body) => moveTicket(workspace, ticketId, body),
    );
    const { user, unmount } = renderApp("/board", workspace.client);
    await findCard(TITLE);
    expect(cardIn("Ready", TITLE)).toBeVisible();

    await user.selectOptions(stageOf(TITLE), "In Progress");

    await waitFor(() => expect(cardIn("In Progress", TITLE)).toBeVisible());
    expect(cardIn("Ready", TITLE)).not.toBeInTheDocument();
    expect(
      workspace.client.transitionTicketStage,
    ).toHaveBeenCalledExactlyOnceWith("tkt_export", {
      target_stage: "in_progress",
    });

    unmount();
    renderApp("/board", workspace.client);
    await findCard(TITLE);
    expect(cardIn("In Progress", TITLE)).toBeVisible();
  });

  it("leaves the card where it was when the move fails", async () => {
    const workspace = createFakeWorkspace();
    const move = createDeferred<OwnerTicketSummary>();
    workspace.client.transitionTicketStage.mockReturnValue(move.promise);
    const { user } = renderApp("/board", workspace.client);
    await findCard(TITLE);

    await user.selectOptions(stageOf(TITLE), "In Review");
    await act(async () =>
      move.reject(apiError(409, "The ticket has no open pull request.")),
    );

    expect(await screen.findByRole("alert")).toHaveTextContent(
      "The ticket has no open pull request.",
    );
    expect(cardIn("Ready", TITLE)).toBeVisible();
    expect(cardIn("In Review", TITLE)).not.toBeInTheDocument();
    expect(stageOf(TITLE)).toHaveValue("ready");
  });

  it("forgets the error once a move succeeds", async () => {
    const workspace = createFakeWorkspace();
    workspace.client.transitionTicketStage
      .mockImplementation(async (ticketId, body) =>
        moveTicket(workspace, ticketId, body),
      )
      .mockRejectedValueOnce(new TypeError("Failed to fetch"));
    const { user } = renderApp("/board", workspace.client);
    await findCard(TITLE);
    await user.selectOptions(stageOf(TITLE), "In Review");
    expect(await screen.findByRole("alert")).toHaveTextContent(
      "Unable to transition ticket stage.",
    );

    await user.selectOptions(stageOf(TITLE), "In Review");

    await waitFor(() => expect(cardIn("In Review", TITLE)).toBeVisible());
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
  });

  it("asks for a blocker before moving to Blocked", async () => {
    const workspace = createFakeWorkspace();
    workspace.client.transitionTicketStage.mockImplementation(
      async (ticketId, body) => moveTicket(workspace, ticketId, body),
    );
    const { user } = renderApp("/board", workspace.client);
    await findCard(TITLE);

    await user.selectOptions(stageOf(TITLE), "Blocked");
    const dialog = screen.getByRole("dialog", { name: /Move to Blocked/ });
    const confirm = within(dialog).getByRole("button", {
      name: "Confirm Blocked",
    });
    await user.click(confirm);
    expect(workspace.client.transitionTicketStage).not.toHaveBeenCalled();

    const field = (name: string) => within(dialog).getByRole("textbox", { name });
    await user.type(field("Blocker Reason"), "No staging access");
    await user.clear(field("Blocker Owner"));
    await user.type(field("Blocker Owner"), "Dana");
    await user.type(field("Next Action"), "Grant access");
    await user.click(confirm);

    await waitFor(() => expect(cardIn("Blocked", TITLE)).toBeVisible());
    expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
    expect(
      workspace.client.transitionTicketStage,
    ).toHaveBeenCalledExactlyOnceWith("tkt_export", {
      target_stage: "blocked",
      blocker: {
        reason: "No staging access",
        owner: "Dana",
        next_action: "Grant access",
      },
    });
    const card = within(await findCard(TITLE));
    expect(card.getByText("No staging access")).toBeVisible();
    expect(card.getByText("Dana")).toBeVisible();
    expect(card.getByText("Grant access")).toBeVisible();
  });

  it.each(["Blocked", "Done"])(
    "sends nothing when the move to %s is cancelled",
    async (stage) => {
      const { client } = createFakeWorkspace();
      const { user } = renderApp("/board", client);
      await findCard(TITLE);

      await user.selectOptions(stageOf(TITLE), stage);
      await user.click(
        within(screen.getByRole("dialog")).getByRole("button", {
          name: "Cancel",
        }),
      );

      expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
      expect(client.transitionTicketStage).not.toHaveBeenCalled();
      expect(cardIn("Ready", TITLE)).toBeVisible();
      expect(stageOf(TITLE)).toHaveValue("ready");
    },
  );

  it("keeps the blocker form open when the server refuses it", async () => {
    const workspace = createFakeWorkspace();
    workspace.client.transitionTicketStage.mockRejectedValue(
      apiError(422, "That owner does not exist."),
    );
    const { user } = renderApp("/board", workspace.client);
    await findCard(TITLE);
    await user.selectOptions(stageOf(TITLE), "Blocked");
    const dialog = screen.getByRole("dialog");
    const reason = within(dialog).getByRole("textbox", {
      name: "Blocker Reason",
    });
    await user.type(reason, "No staging access");
    await user.type(
      within(dialog).getByRole("textbox", { name: "Next Action" }),
      "Grant access",
    );

    await user.click(
      within(dialog).getByRole("button", { name: "Confirm Blocked" }),
    );

    expect(await within(dialog).findByRole("alert")).toHaveTextContent(
      "That owner does not exist.",
    );
    expect(reason).toHaveValue("No staging access");
    expect(cardIn("Ready", TITLE)).toBeVisible();
  });

  it("confirms a ticket before it is done", async () => {
    const workspace = createFakeWorkspace({
      tickets: [makeTicket({ stage: "in_review" })],
    });
    workspace.client.transitionTicketStage.mockImplementation(
      async (ticketId, body) => moveTicket(workspace, ticketId, body),
    );
    const { user } = renderApp("/board", workspace.client);
    await findCard(TITLE);

    await user.selectOptions(stageOf(TITLE), "Done");
    const markDone = screen.getByRole("button", { name: "Mark Done" });
    expect(markDone).toBeDisabled();
    for (const checkbox of screen.getAllByRole("checkbox")) {
      await user.click(checkbox);
    }
    expect(workspace.client.transitionTicketStage).not.toHaveBeenCalled();
    await user.click(markDone);

    await waitFor(() => expect(cardIn("Done", TITLE)).toBeVisible());
    expect(
      workspace.client.transitionTicketStage,
    ).toHaveBeenCalledExactlyOnceWith("tkt_export", {
      target_stage: "done",
      verified: true,
      pr_merged: true,
    });
    expect(stageOf(TITLE)).toBeDisabled();
  });
});

describe("filters", () => {
  const filter = (name: string) => screen.getByRole("combobox", { name });
  const textFilter = () =>
    screen.getByRole("searchbox", { name: "Filter board text" });
  const searchOf = (history: Parameters<typeof currentUrl>[0]) =>
    new URLSearchParams(history.location.search);

  const TICKETS = [
    makeTicket(),
    makeTicket({
      id: "tkt_notes",
      title: "Write the notes",
      kind: "non_code",
      stage: "blocked",
    }),
  ];

  it("applies every filter in the URL", async () => {
    const { client } = createFakeWorkspace({
      tickets: [makeTicket({ assigned_agent_id: "agent_ada" }), TICKETS[1]!],
    });
    renderApp(
      "/board?productId=prod_core&projectId=proj_launch&agentId=agent_ada&stage=ready&kind=code&includeCompleted=true&q=export",
      client,
    );

    await findCard("Build the export job");
    expect(
      screen.queryByRole("article", { name: "Ticket Write the notes" }),
    ).not.toBeInTheDocument();
    await waitFor(() =>
      expect(filter("Filter by product")).toHaveValue("prod_core"),
    );
    expect(filter("Filter by project")).toHaveValue("proj_launch");
    expect(filter("Filter by agent")).toHaveValue("agent_ada");
    expect(filter("Filter by stage")).toHaveValue("ready");
    expect(filter("Filter by ticket kind")).toHaveValue("code");
    expect(textFilter()).toHaveValue("export");
    expect(
      screen.getByRole("button", { name: "Show completed" }),
    ).toHaveAttribute("aria-pressed", "true");
    expect(client.listTickets).toHaveBeenLastCalledWith(
      {
        product_id: "prod_core",
        project_id: "proj_launch",
        agent_id: "agent_ada",
        stage: "ready",
        kind: "code",
        blocked_only: undefined,
        include_completed: true,
        q: "export",
      },
      expect.any(AbortSignal),
    );
  });

  it("writes chosen filters to the URL, which shows the same board again", async () => {
    const { client } = createFakeWorkspace({ tickets: TICKETS });
    const { user, history, unmount } = renderApp("/board", client);
    await findCard("Build the export job");

    await user.selectOptions(filter("Filter by ticket kind"), "Non-Code");
    await waitFor(() =>
      expect(
        screen.queryByRole("article", { name: "Ticket Build the export job" }),
      ).not.toBeInTheDocument(),
    );
    await user.type(textFilter(), "the notes");
    await waitFor(() => expect(searchOf(history).get("q")).toBe("the notes"));
    await user.click(screen.getByRole("button", { name: "Blocked only" }));
    await waitFor(() =>
      expect(Object.fromEntries(searchOf(history))).toEqual({
        kind: "non_code",
        q: "the notes",
        blockedOnly: "true",
      }),
    );
    const url = currentUrl(history);

    unmount();
    renderApp(url, client);
    await findCard("Write the notes");
    expect(filter("Filter by ticket kind")).toHaveValue("non_code");
    expect(textFilter()).toHaveValue("the notes");
    expect(
      screen.getByRole("button", { name: "Blocked only" }),
    ).toHaveAttribute("aria-pressed", "true");
    expect(client.listTickets).toHaveBeenLastCalledWith(
      expect.objectContaining({
        kind: "non_code",
        q: "the notes",
        blocked_only: true,
      }),
      expect.any(AbortSignal),
    );
  });

  it("clears every filter but keeps the open ticket", async () => {
    const { client } = createFakeWorkspace({ tickets: TICKETS });
    const { user, history } = renderApp(
      "/board?ticket=tkt_notes&kind=non_code&q=notes",
      client,
    );
    await findCard("Write the notes");

    await user.click(screen.getByRole("button", { name: "Clear Filters" }));

    await waitFor(() =>
      expect(currentUrl(history)).toBe("/board?ticket=tkt_notes"),
    );
    expect(textFilter()).toHaveValue("");
    expect(await findCard("Build the export job")).toBeVisible();
  });

  it("follows the browser back to the earlier filters", async () => {
    const { client } = createFakeWorkspace({ tickets: TICKETS });
    const { user, history } = renderApp("/board?q=notes", client);
    await findCard("Write the notes");
    await user.click(screen.getByRole("button", { name: "Clear Filters" }));
    await findCard("Build the export job");

    act(() => history.back());

    await waitFor(() => expect(textFilter()).toHaveValue("notes"));
    await waitFor(() =>
      expect(
        screen.queryByRole("article", { name: "Ticket Build the export job" }),
      ).not.toBeInTheDocument(),
    );
  });
});

describe("the board", () => {
  it("shows the backlog only on request", async () => {
    const { client } = createFakeWorkspace({
      tickets: [makeTicket({ stage: "backlog" })],
    });
    const { user } = renderApp("/board", client);
    const backlog = await screen.findByRole("switch", { name: /^Backlog/ });
    expect(backlog).not.toBeChecked();
    expect(
      screen.queryByRole("region", { name: "Backlog column" }),
    ).not.toBeInTheDocument();

    await user.click(backlog);

    expect(backlog).toBeChecked();
    await waitFor(() =>
      expect(cardIn("Backlog", "Build the export job")).toBeVisible(),
    );
  });

  it("opens a ticket from its card and closes it again", async () => {
    const { client } = createFakeWorkspace();
    const { user, history } = renderApp("/board", client);
    const card = await findCard("Build the export job");

    await user.click(
      within(card).getByRole("button", { name: "Build the export job" }),
    );
    const pane = await screen.findByRole("complementary", {
      name: "Ticket detail pane",
    });
    expect(currentUrl(history)).toBe("/board?ticket=tkt_export");

    await user.click(await within(pane).findByRole("button", { name: "Close" }));
    await waitFor(() => expect(currentUrl(history)).toBe("/board"));
    expect(
      screen.queryByRole("complementary", { name: "Ticket detail pane" }),
    ).not.toBeInTheDocument();
  });

  it.each([
    [
      "a signed-out owner",
      apiError(401, "No session."),
      "Sign in as workspace owner to view and manage live tickets.",
    ],
    [
      "an unreachable server",
      new TypeError("Failed to fetch"),
      "dispatch-server is unreachable",
    ],
  ])("explains an empty board to %s", async (_name, error, message) => {
    const { client } = createFakeWorkspace();
    client.listTickets.mockRejectedValueOnce(error);
    const { user } = renderApp("/board", client);
    expect(await screen.findByText(message, { exact: false })).toBeVisible();

    await user.click(screen.getByRole("button", { name: "Retry" }));

    expect(await findCard("Build the export job")).toBeVisible();
  });
});
