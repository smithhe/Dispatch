import { act, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, onTestFinished, vi } from "vitest";
import {
  apiError,
  createDeferred,
  createFakeWorkspace,
  makeChatEvent,
  makeChatSession,
  makeCommsRoom,
  makeInboxCard,
  ORG_ID,
} from "../test/fakeClient";
import { currentUrl, renderApp } from "../test/renderWithClient";
import type {
  ApiMetaResponse,
  ChatSessionListResponse,
  CommsRoomListResponse,
  DashboardResponse,
  InboxListResponse,
} from "../types";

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

describe("open Inbox", () => {
  it("gains and loses the approval of a product's chat without a reload", async () => {
    const title = "Chat Approval Request: Release check";
    const workspace = createFakeWorkspace();
    renderApp("/inbox", workspace.client);
    await waitFor(() => expect(workspace.chatStream.openCount()).toBe(1));
    await waitFor(() => expect(workspace.client.listInbox).toHaveBeenCalled());
    await act(async () => {});
    expect(screen.queryByRole("option", { name: new RegExp(title) })).toBeNull();

    workspace.state.inboxCards = [makeInboxCard({ title })];
    workspace.state.attention = { total_attention_count: 1 };
    workspace.chatStream.emit(
      makeChatEvent({
        kind: "approval_requested",
        latest_event_seq: 2,
        pending_approval_count: 1,
      }),
    );
    expect(
      await screen.findByRole("option", { name: new RegExp(title) }),
    ).toBeVisible();
    expect(
      await screen.findByLabelText("1 item needs attention"),
    ).toBeInTheDocument();

    workspace.state.inboxCards = [];
    workspace.state.attention = {};
    workspace.chatStream.emit(
      makeChatEvent({ kind: "approval_resolved", latest_event_seq: 3 }),
    );
    await waitFor(() => {
      expect(
        screen.queryByRole("option", { name: new RegExp(title) }),
      ).toBeNull();
      expect(screen.queryByLabelText("1 item needs attention")).toBeNull();
    });
  });

  const title = "Chat Approval Request: Release check";
  const approval = () => screen.queryByRole("option", { name: new RegExp(title) });

  it.each([
    ["approval_requested", [], [makeInboxCard({ title })]],
    ["approval_resolved", [makeInboxCard({ title })], []],
  ] as const)(
    "does not settle for a first answer that is older than an %s",
    async (kind, before, after) => {
      const workspace = createFakeWorkspace({ inboxCards: [...before] });
      const { listInbox } = workspace.client;
      const outdated = await listInbox();
      listInbox.mockClear();
      const firstLoad = createDeferred<InboxListResponse>();
      listInbox.mockReturnValueOnce(firstLoad.promise);
      renderApp("/inbox", workspace.client);
      await waitFor(() => expect(workspace.chatStream.openCount()).toBe(1));
      await waitFor(() => expect(listInbox).toHaveBeenCalled());

      workspace.state.inboxCards = [...after];
      workspace.chatStream.emit(makeChatEvent({ kind, latest_event_seq: 2 }));
      // The answer is on its way, and a second request would only join the first.
      expect(listInbox).toHaveBeenCalledTimes(1);

      await act(async () => firstLoad.resolve(outdated));
      await waitFor(() => expect(listInbox).toHaveBeenCalledTimes(2));
      await waitFor(() =>
        expect(approval() !== null).toBe(after.length > 0),
      );
    },
  );

  /** Opens an Inbox that is up to date, and then adds an approval that no event announces. */
  async function openInboxAndMissApproval() {
    const workspace = createFakeWorkspace();
    const { client, chatStream, state } = workspace;
    renderApp("/inbox", client);
    await waitFor(() => expect(chatStream.openCount()).toBe(1));
    await waitFor(() => expect(client.listInbox).toHaveBeenCalled());
    chatStream.setState("open");
    chatStream.emit(
      makeChatEvent({ kind: "session_snapshot", session_id: "chat_1" }),
      makeChatEvent({ kind: "session_snapshot", session_id: "chat_2" }),
    );
    // Long enough for a refresh that the greeting of a connection should not cause.
    await act(() => vi.advanceTimersByTimeAsync(1_000));
    expect(client.listInbox).toHaveBeenCalledTimes(1);
    expect(approval()).toBeNull();

    state.inboxCards = [makeInboxCard({ title })];
    state.attention = { total_attention_count: 1 };
    return workspace;
  }

  it("catches up with what it missed while only the chat stream was down", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    onTestFinished(() => void vi.useRealTimers());
    const { client, chatStream } = await openInboxAndMissApproval();
    chatStream.setState("reconnecting", "open");

    await act(() => vi.advanceTimersByTimeAsync(1_000));
    expect(approval()).toBeVisible();
    expect(screen.getByLabelText("1 item needs attention")).toBeInTheDocument();
    expect(client.listInbox).toHaveBeenCalledTimes(2);
  });

  it("catches up once with what the chat stream dropped, however many chats there are", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    onTestFinished(() => void vi.useRealTimers());
    const { client, chatStream } = await openInboxAndMissApproval();
    chatStream.emit(
      ...["chat_1", "chat_2", "chat_3"].map((session_id) =>
        makeChatEvent({ kind: "session_snapshot", session_id }),
      ),
    );

    await act(() => vi.advanceTimersByTimeAsync(1_000));
    expect(approval()).toBeVisible();
    expect(screen.getByLabelText("1 item needs attention")).toBeInTheDocument();
    expect(client.listInbox).toHaveBeenCalledTimes(2);
  });

  it.each(["reconnected", "dropped events"])(
    "catches up once when an approval follows right after the chat stream %s",
    async (cause) => {
      vi.useFakeTimers({ shouldAdvanceTime: true });
      onTestFinished(() => void vi.useRealTimers());
      const { client, chatStream } = await openInboxAndMissApproval();
      if (cause === "reconnected") {
        chatStream.setState("reconnecting", "open");
      } else {
        chatStream.emit(
          makeChatEvent({ kind: "session_snapshot", session_id: "chat_1" }),
        );
      }
      // The refresh for that is scheduled, but not under way yet.
      expect(client.listInbox).toHaveBeenCalledTimes(1);
      chatStream.emit(
        makeChatEvent({ kind: "approval_requested", latest_event_seq: 2 }),
      );

      await act(() => vi.advanceTimersByTimeAsync(1_000));
      expect(approval()).toBeVisible();
      expect(
        screen.getByLabelText("1 item needs attention"),
      ).toBeInTheDocument();
      expect(client.listInbox).toHaveBeenCalledTimes(2);
    },
  );
});

describe("live updates", () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  const unreadChats = [makeChatSession({ needs_attention: true })];
  const chatBadge = () =>
    screen.findByLabelText("1 need attention: 1 in Direct, 0 in Rooms");

  it("outlive a failed refresh of the chats", async () => {
    const workspace = createFakeWorkspace({ chatSessions: [makeChatSession()] });
    renderApp("/board", workspace.client);
    await waitFor(() => expect(workspace.chatStream.openCount()).toBe(1));
    const { listChatSessions } = workspace.client;
    listChatSessions.mockClear();
    listChatSessions.mockRejectedValueOnce(apiError(503, "The store is offline."));

    workspace.chatStream.emit(makeChatEvent({ kind: "session_updated" }));
    await waitFor(() => expect(listChatSessions).toHaveBeenCalled());
    await act(async () => {});

    expect(workspace.chatStream.openCount()).toBe(1);
    expect(workspace.chatStream.connections).toHaveLength(1);
    workspace.chatStream.emit(
      makeChatEvent({
        kind: "message_completed",
        latest_event_seq: 2,
        needs_attention: true,
      }),
    );
    expect(await chatBadge()).toBeInTheDocument();
  });

  it("start although the chats could not be loaded, and once only", async () => {
    const dashboard = createDeferred<DashboardResponse>();
    const workspace = createFakeWorkspace({ chatSessions: unreadChats });
    const answer = await workspace.client.getDashboard();
    workspace.client.getDashboard.mockReturnValueOnce(dashboard.promise);
    workspace.client.listChatSessions.mockRejectedValueOnce(
      apiError(503, "The store is offline."),
    );
    // The rooms could tell the org as well.
    workspace.client.listCommsRooms.mockReturnValue(
      createDeferred<CommsRoomListResponse>().promise,
    );
    renderApp("/board", workspace.client);
    await waitFor(() =>
      expect(workspace.client.listChatSessions).toHaveBeenCalled(),
    );
    // Opening it now would mean opening it again once the org is known.
    await act(async () => {});
    expect(workspace.chatStream.connections).toHaveLength(0);

    await act(async () => dashboard.resolve(answer));
    await waitFor(() => expect(workspace.chatStream.openCount()).toBe(1));
    expect(workspace.chatStream.connections).toEqual([
      expect.objectContaining({ orgId: answer.org_id }),
    ]);
    // The first event makes up for the chats that are missing.
    workspace.chatStream.emit(makeChatEvent({ kind: "session_snapshot" }));
    expect(await chatBadge()).toBeInTheDocument();
  });

  it("do not wait for chats that are still loading", async () => {
    const chats = createDeferred<ChatSessionListResponse>();
    const workspace = createFakeWorkspace();
    const { listChatSessions } = workspace.client;
    listChatSessions.mockReturnValueOnce(chats.promise);
    renderApp("/board", workspace.client);

    await waitFor(() => expect(workspace.chatStream.openCount()).toBe(1));
    workspace.chatStream.emit(
      makeChatEvent({ kind: "message_completed", needs_attention: true }),
    );
    expect(await chatBadge()).toBeInTheDocument();
    expect(listChatSessions).toHaveBeenCalledTimes(1);

    // The answer may be older than the event, so it is not the last word.
    await act(async () => chats.resolve({ org_id: ORG_ID, sessions: [] }));
    await waitFor(() => expect(listChatSessions).toHaveBeenCalledTimes(2));
    expect(workspace.chatStream.connections).toHaveLength(1);
  });

  it("start with the org of the rooms when the dashboard fails and the chats hang", async () => {
    const workspace = createFakeWorkspace();
    workspace.client.getDashboard.mockRejectedValue(
      apiError(503, "The store is offline."),
    );
    workspace.client.listChatSessions.mockReturnValue(
      createDeferred<ChatSessionListResponse>().promise,
    );
    renderApp("/board", workspace.client);

    await waitFor(() => expect(workspace.chatStream.openCount()).toBe(1));
    expect(workspace.chatStream.connections).toEqual([
      expect.objectContaining({ orgId: ORG_ID }),
    ]);
    workspace.chatStream.emit(
      makeChatEvent({ kind: "message_completed", needs_attention: true }),
    );
    expect(await chatBadge()).toBeInTheDocument();
  });

  it("do not load the chats again for a snapshot of one that is loading", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    const chats = createDeferred<ChatSessionListResponse>();
    const workspace = createFakeWorkspace();
    const { listChatSessions } = workspace.client;
    listChatSessions.mockReturnValueOnce(chats.promise);
    renderApp("/board", workspace.client);
    await waitFor(() => expect(workspace.chatStream.openCount()).toBe(1));

    workspace.chatStream.emit(makeChatEvent({ kind: "session_snapshot" }));
    await act(async () =>
      chats.resolve({ org_id: ORG_ID, sessions: unreadChats }),
    );
    expect(await chatBadge()).toBeInTheDocument();
    await act(() => vi.advanceTimersByTimeAsync(5_000));
    expect(listChatSessions).toHaveBeenCalledTimes(1);

    // One that is not in the answer is new.
    workspace.chatStream.emit(
      makeChatEvent({ kind: "session_snapshot", session_id: "chat_new" }),
    );
    await act(() => vi.advanceTimersByTimeAsync(1_000));
    expect(listChatSessions).toHaveBeenCalledTimes(2);
  });

  it("start when nothing at all could be loaded", async () => {
    const workspace = createFakeWorkspace();
    for (const method of [
      "getDashboard",
      "listChatSessions",
      "listCommsRooms",
    ] as const) {
      workspace.client[method].mockRejectedValue(apiError(503, "Starting up."));
    }
    renderApp("/board", workspace.client);

    await waitFor(() => {
      expect(workspace.chatStream.openCount()).toBe(1);
      expect(workspace.commsStream.openCount()).toBe(1);
    });
  });

  it("do not have to wait for an event to load the chats that failed", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    const workspace = createFakeWorkspace({ chatSessions: unreadChats });
    const { listChatSessions } = workspace.client;
    listChatSessions.mockRejectedValueOnce(apiError(503, "Starting up."));
    renderApp("/board", workspace.client);
    await waitFor(() => expect(workspace.chatStream.openCount()).toBe(1));
    expect(listChatSessions).toHaveBeenCalledTimes(1);

    await act(() => vi.advanceTimersByTimeAsync(20_000));
    expect(await chatBadge()).toBeInTheDocument();
    // Once loaded, only the stream keeps them fresh.
    await act(() => vi.advanceTimersByTimeAsync(60_000));
    expect(listChatSessions).toHaveBeenCalledTimes(2);
  });

  it.each([401, 403, 404])(
    "do not keep asking for chats that were refused with a %i",
    async (status) => {
      vi.useFakeTimers({ shouldAdvanceTime: true });
      const { client, chatStream } = createFakeWorkspace();
      client.listChatSessions.mockRejectedValue(apiError(status, "No."));
      renderApp("/board", client);
      await waitFor(() => expect(chatStream.openCount()).toBe(1));

      await act(() => vi.advanceTimersByTimeAsync(5 * 60_000));
      expect(client.listChatSessions).toHaveBeenCalledTimes(1);
    },
  );

  it.each([408, 429, 500, 503])(
    "keep asking for chats after a %i",
    async (status) => {
      vi.useFakeTimers({ shouldAdvanceTime: true });
      const { client, chatStream } = createFakeWorkspace();
      client.listChatSessions.mockRejectedValue(apiError(status, "Not now."));
      renderApp("/board", client);
      await waitFor(() => expect(chatStream.openCount()).toBe(1));

      await act(() => vi.advanceTimersByTimeAsync(60_000));
      expect(client.listChatSessions).toHaveBeenCalledTimes(4);
    },
  );

  it.each(["/board", "/chat", "/comms"])(
    "say so on %s while a stream is down",
    async (path) => {
      const { client, chatStream, commsStream } = createFakeWorkspace();
      renderApp(path, client);
      await waitFor(() => {
        expect(chatStream.openCount()).toBe(1);
        expect(commsStream.openCount()).toBe(1);
      });
      const notices = () => screen.queryAllByText(/live updates/i);
      chatStream.setState("connecting", "open");
      commsStream.setState("connecting", "open");
      expect(notices()).toEqual([]);

      for (const stream of [chatStream, commsStream]) {
        stream.setState("reconnecting");
        expect(notices()[0]).toHaveTextContent("Reconnecting live updates");
        expect(notices()[0]!.closest('[role="status"]')).not.toBeNull();
        stream.setState("error");
        expect(notices()[0]).toHaveTextContent("Live updates stopped");
        stream.setState("reconnecting", "open");
        expect(notices()).toEqual([]);
      }
    },
  );
});

describe("server status", () => {
  const refreshDashboard = (
    { chatStream }: ReturnType<typeof createFakeWorkspace>,
    seq: number,
  ) =>
    chatStream.emit(
      makeChatEvent({ kind: "turn_completed", latest_event_seq: seq }),
    );

  it("is no longer offline once another request succeeds", async () => {
    const workspace = createFakeWorkspace();
    const { getMeta, getDashboard, listChatSessions } = workspace.client;
    const offline = new TypeError("Failed to fetch");
    getMeta.mockRejectedValue(offline);
    renderApp("/board", workspace.client);
    await waitFor(() => expect(workspace.chatStream.openCount()).toBe(1));
    await waitFor(() => expect(getMeta).toHaveBeenCalled());
    expect(screen.getByText("API offline (fallback)")).toBeVisible();

    // Let the page finish loading, so that only the refreshes below are left to answer.
    await act(async () => {});
    // Failures prove nothing, so they must not ask again. The event refreshes the chats too,
    // a little later than the dashboard.
    getDashboard.mockRejectedValueOnce(offline);
    listChatSessions.mockRejectedValueOnce(offline);
    for (const read of [getDashboard, listChatSessions, getMeta]) {
      read.mockClear();
    }
    refreshDashboard(workspace, 2);
    await waitFor(() => {
      expect(getDashboard).toHaveBeenCalledTimes(1);
      expect(listChatSessions).toHaveBeenCalledTimes(1);
    });
    await act(async () => {});
    expect(getMeta).not.toHaveBeenCalled();
    expect(screen.getByText("API offline (fallback)")).toBeVisible();

    getMeta.mockReset();
    getMeta.mockImplementation(createFakeWorkspace().client.getMeta);
    refreshDashboard(workspace, 3);
    expect(await screen.findByText("API v0.1.0")).toBeVisible();
    expect(screen.queryByText("API offline (fallback)")).toBeNull();
    expect(getMeta).toHaveBeenCalledTimes(1);
  });

  /** A workspace whose boot requests are answered by the test, in any order it likes. */
  function renderBooting() {
    const workspace = createFakeWorkspace();
    const { client } = workspace;
    const boot = {
      meta: createDeferred<ApiMetaResponse>(),
      dashboard: createDeferred<DashboardResponse>(),
      sessions: createDeferred<ChatSessionListResponse>(),
      rooms: createDeferred<CommsRoomListResponse>(),
    };
    client.getMeta.mockReturnValueOnce(boot.meta.promise);
    client.getDashboard.mockReturnValueOnce(boot.dashboard.promise);
    client.listChatSessions.mockReturnValueOnce(boot.sessions.promise);
    client.listCommsRooms.mockReturnValue(boot.rooms.promise);
    renderApp("/settings", client);
    return { client, boot };
  }
  const answer = createFakeWorkspace().client;
  const offline = () => new TypeError("Failed to fetch");

  it.each([
    ["just after it failed, before that is shown", ["meta", "dashboard"]],
    ["while the server is being asked", ["dashboard", "meta"]],
  ] as const)("notices a request that succeeds %s", async (_when, order) => {
    const { client, boot } = renderBooting();
    await waitFor(() => expect(client.getDashboard).toHaveBeenCalled());
    const dashboard = await answer.getDashboard();
    // Everything has settled before React gets to render any of it.
    await act(async () => {
      for (const settled of order) {
        if (settled === "meta") boot.meta.reject(offline());
        else boot.dashboard.resolve(dashboard);
        await Promise.resolve();
      }
    });

    expect(await screen.findByText("API v0.1.0")).toBeVisible();
    expect(client.getMeta).toHaveBeenCalledTimes(2);
  });

  it("is asked once however many requests succeed together", async () => {
    const { client, boot } = renderBooting();
    client.getMeta.mockRejectedValue(offline());
    boot.meta.reject(offline());
    // The page's own reads succeed, and each asks again in vain.
    await waitFor(() => expect(client.getSettings).toHaveBeenCalled());
    expect(await screen.findByText("API offline (fallback)")).toBeVisible();
    const again = createDeferred<ApiMetaResponse>();
    client.getMeta.mockReset().mockReturnValueOnce(again.promise);

    const [dashboard, sessions, rooms] = await Promise.all([
      answer.getDashboard(),
      answer.listChatSessions(),
      answer.listCommsRooms(),
    ]);
    await act(async () => {
      boot.dashboard.resolve(dashboard);
      boot.sessions.resolve(sessions);
      boot.rooms.resolve(rooms);
    });
    expect(client.getMeta).toHaveBeenCalledTimes(1);

    await act(async () => again.resolve(await answer.getMeta()));
    expect(await screen.findByText("API v0.1.0")).toBeVisible();
    await act(async () => {});
    expect(client.getMeta).toHaveBeenCalledTimes(1);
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
