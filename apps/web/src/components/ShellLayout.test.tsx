import { act, screen, waitFor, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import {
  apiError,
  createDeferred,
  createFakeWorkspace,
  makeChatEvent,
  makeChatSession,
  makeCommsRoom,
} from "../test/fakeClient";
import { currentUrl, renderApp } from "../test/renderWithClient";
import type { DashboardResponse } from "../types";

const primaryNav = () =>
  screen.getByRole("navigation", { name: "Primary navigation" });

describe("navigation", () => {
  it.each([
    ["Dashboard", "/dashboard"],
    ["Board", "/board"],
    ["Inbox", "/inbox"],
    ["Agents & Teams", "/agents"],
    ["Routines", "/routines"],
    ["Projects", "/projects"],
    ["Products", "/products"],
    ["Settings", "/settings"],
  ])("opens %s and marks it as the current page", async (name, path) => {
    const { client } = createFakeWorkspace();
    const start = path === "/board" ? "/dashboard" : "/board";
    const { user, history } = renderApp(start, client);
    const link = await screen.findByRole("link", { name });
    expect(link).not.toHaveAttribute("aria-current");

    await user.click(link);

    await waitFor(() => expect(currentUrl(history)).toBe(path));
    const current = within(primaryNav())
      .getAllByRole("link")
      .filter((item) => item.getAttribute("aria-current") === "page");
    expect(current).toEqual([screen.getByRole("link", { name })]);
  });

  it.each([
    ["/", "Board"],
    ["/goals", "Projects"],
    ["/schedules", "Routines"],
  ])("marks the page that %s leads to", async (path, name) => {
    const { client } = createFakeWorkspace();
    renderApp(path, client);

    expect(await screen.findByRole("link", { name })).toHaveAttribute(
      "aria-current",
      "page",
    );
  });

  it("hands over to the chat workspace, which leads back", async () => {
    const { client } = createFakeWorkspace();
    const { user, history } = renderApp("/projects", client);

    await user.click(await screen.findByRole("link", { name: "Chat" }));

    await screen.findByRole("navigation", { name: "Chat workspace sections" });
    expect(currentUrl(history)).toBe("/chat");
    expect(
      screen.queryByRole("navigation", { name: "Primary navigation" }),
    ).not.toBeInTheDocument();

    await user.click(screen.getByRole("link", { name: /back to projects/i }));
    await waitFor(() => expect(currentUrl(history)).toBe("/projects"));
    expect(primaryNav()).toBeInTheDocument();
  });

  it("names the workspace, the server, and the page", async () => {
    const { client } = createFakeWorkspace({ orgName: "Acme Robotics" });
    renderApp("/board", client);

    expect(
      await screen.findByRole("link", { name: /Dispatch.*Acme Robotics/ }),
    ).toBeVisible();
    expect(await screen.findByText("API v0.1.0")).toBeVisible();
    expect(
      within(screen.getByRole("main")).getByRole("heading", { name: "Board" }),
    ).toBeVisible();
  });

  it("stays usable while the server is unreachable", async () => {
    const fail = async () => {
      throw new TypeError("Failed to fetch");
    };
    const { client } = createFakeWorkspace(
      {},
      {
        getMeta: fail,
        getDashboard: fail,
        listChatSessions: fail,
        listCommsRooms: fail,
      },
    );
    const { user, history } = renderApp("/board", client);
    expect(await screen.findByText("API offline (fallback)")).toBeVisible();

    await user.click(screen.getByRole("link", { name: "Products" }));
    await waitFor(() => expect(currentUrl(history)).toBe("/products"));
  });
});

describe("attention badges", () => {
  it("shows no badge when nothing needs attention", async () => {
    const { client, chatStream } = createFakeWorkspace();
    renderApp("/board", client);
    await waitFor(() => expect(chatStream.openCount()).toBe(1));

    expect(within(primaryNav()).queryByLabelText(/needs? attention/)).toBeNull();
  });

  it("counts Inbox items, chats, and rooms", async () => {
    const { client } = createFakeWorkspace({
      attention: { total_attention_count: 4 },
      chatSessions: [
        makeChatSession({ needs_attention: true }),
        makeChatSession({ id: "chat_read" }),
        makeChatSession({
          id: "chat_archived",
          status: "archived",
          needs_attention: true,
        }),
      ],
      commsRooms: [
        makeCommsRoom({ status: "needs_owner_input" }),
        makeCommsRoom({ id: "room_quiet" }),
      ],
    });
    renderApp("/board", client);

    const inbox = await screen.findByRole("link", { name: /^Inbox/ });
    expect(
      await within(inbox).findByLabelText("4 items need attention"),
    ).toHaveTextContent("4");
    expect(
      await within(screen.getByRole("link", { name: /^Chat/ })).findByLabelText(
        "2 need attention: 1 in Direct, 1 in Rooms",
      ),
    ).toHaveTextContent("2");
  });

  it("catches up after a reconnect", async () => {
    const workspace = createFakeWorkspace({
      attention: { total_attention_count: 1 },
      chatSessions: [makeChatSession()],
      commsRooms: [makeCommsRoom()],
    });
    renderApp("/board", workspace.client);
    expect(
      await screen.findByLabelText("1 item needs attention"),
    ).toBeInTheDocument();
    await waitFor(() => {
      expect(workspace.chatStream.openCount()).toBe(1);
      expect(workspace.commsStream.openCount()).toBe(1);
    });

    // Everything below changes while neither stream is connected.
    workspace.chatStream.setState("open", "reconnecting");
    workspace.commsStream.setState("open", "reconnecting");
    workspace.state.attention = { total_attention_count: 3 };
    workspace.state.chatSessions = [makeChatSession({ needs_attention: true })];
    workspace.state.commsRooms = [
      makeCommsRoom({ status: "needs_owner_input" }),
      makeCommsRoom({ id: "room_paused", status: "paused" }),
    ];
    workspace.chatStream.setState("open");
    workspace.commsStream.setState("open");

    expect(
      await screen.findByLabelText("3 items need attention"),
    ).toBeInTheDocument();
    expect(
      await screen.findByLabelText("3 need attention: 1 in Direct, 2 in Rooms"),
    ).toBeInTheDocument();
  });

  it("keeps the last counts when a refresh fails", async () => {
    const workspace = createFakeWorkspace({
      attention: { total_attention_count: 2 },
    });
    renderApp("/board", workspace.client);
    await screen.findByLabelText("2 items need attention");
    await waitFor(() => expect(workspace.commsStream.openCount()).toBe(1));
    const refresh = createDeferred<DashboardResponse>();
    workspace.client.getDashboard
      .mockClear()
      .mockReturnValue(refresh.promise);

    workspace.commsStream.setState("open", "reconnecting", "open");
    await waitFor(() => expect(workspace.client.getDashboard).toHaveBeenCalled());
    await act(async () => refresh.reject(apiError(503, "The store is offline.")));

    expect(screen.getByLabelText("2 items need attention")).toBeInTheDocument();
  });
});

describe("running chats", () => {
  async function openChats() {
    const workspace = createFakeWorkspace({
      chatSessions: [
        makeChatSession({ title: "Plan the rollout" }),
        makeChatSession({ id: "chat_other", title: "Write the notes" }),
      ],
    });
    renderApp("/chat", workspace.client);
    // The title is also in the open chat's header; only the list row is a button.
    await screen.findByRole("button", { name: /^Plan the rollout/ });
    await waitFor(() => expect(workspace.chatStream.openCount()).toBe(1));
    return workspace.chatStream;
  }
  const row = (title: string) =>
    screen.getByRole("button", { name: new RegExp(`^${title}`) });
  const isRunning = (title: string) =>
    within(row(title)).queryByRole("status", { name: "In progress" }) !== null;

  const runningTurn = makeChatEvent({
    kind: "turn_running",
    turn_id: "turn_1",
    turn_status: "running",
    latest_event_seq: 5,
  });

  it("believes a snapshot over an older running event", async () => {
    const stream = await openChats();
    stream.emit(runningTurn);
    expect(isRunning("Plan the rollout")).toBe(true);
    expect(isRunning("Write the notes")).toBe(false);

    stream.emit(
      makeChatEvent({ kind: "session_snapshot", latest_event_seq: 5 }),
      makeChatEvent({
        session_id: "chat_other",
        kind: "session_snapshot",
        latest_event_seq: 2,
        active_turn_ids: ["turn_2"],
      }),
    );

    expect(isRunning("Plan the rollout")).toBe(false);
    expect(isRunning("Write the notes")).toBe(true);
  });

  it("stops showing a chat as running while it waits for an approval", async () => {
    const stream = await openChats();
    stream.emit(runningTurn);

    stream.emit(
      makeChatEvent({
        kind: "approval_requested",
        turn_id: "turn_1",
        latest_event_seq: 6,
        needs_attention: true,
        pending_approval_count: 1,
      }),
    );

    expect(isRunning("Plan the rollout")).toBe(false);
    expect(
      within(row("Plan the rollout")).getByText("Needs input"),
    ).toBeVisible();
  });

  it("shows a steered chat as running again", async () => {
    const stream = await openChats();
    stream.emit(
      makeChatEvent({ kind: "approval_requested", latest_event_seq: 6 }),
    );
    expect(isRunning("Plan the rollout")).toBe(false);

    stream.emit(
      makeChatEvent({
        kind: "turn_steered",
        turn_id: "turn_1",
        latest_event_seq: 7,
      }),
    );

    expect(isRunning("Plan the rollout")).toBe(true);
  });

  it("ignores a running event that arrives after the turn ended", async () => {
    const stream = await openChats();
    stream.emit(
      runningTurn,
      makeChatEvent({
        kind: "turn_completed",
        turn_id: "turn_1",
        turn_status: "completed",
        latest_event_seq: 8,
      }),
      { ...runningTurn, latest_event_seq: 6 },
    );

    expect(isRunning("Plan the rollout")).toBe(false);
  });
});
