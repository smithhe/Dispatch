import { createMemoryHistory } from "@tanstack/react-router";
import { act, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";
import type {
  CommsEventsStreamOptions,
  CommsRoomListParams,
  DispatchApiClient,
  GlobalChatStreamOptions,
} from "../api/client";
import { App } from "../App";
import { roomNeedsAttention } from "../lib/commsRooms";
import { resolveChatMode, returnTargetFor } from "../lib/chatWorkspace";
import { makeQuestion } from "../test/agentQuestionFixture";
import type {
  AgentChatSessionSummary,
  CommsRoomSummary,
  OrgChatStreamEvent,
} from "../types";

const NOW = "2026-12-27T18:00:00Z";
const ORG_ID = "org_demo";

const AGENT = {
  id: "agent_lead",
  org_id: ORG_ID,
  team_id: "team_eng",
  team_name: "Core Engineering",
  name: "Lead Engineer",
  role: "lead_engineer",
  runtime: "codex",
  host_id: "host_local",
  host_name: "Local Host",
  host_status: "online",
  harness_auth_status: "connected",
  direct_report_ids: [],
  status: "active",
  chat_autonomy_mode: "approval_required",
  presence: "idle",
  credential_grants: [],
  execution_permissions: [],
  tokens: [],
};

function makeSession(id: string, title: string) {
  return {
    id,
    org_id: ORG_ID,
    agent_id: AGENT.id,
    agent_name: AGENT.name,
    agent_role: AGENT.role,
    agent_runtime_kind: "codex",
    agent_status: "active",
    agent_chat_autonomy_mode: "approval_required",
    effective_autonomy_mode: "approval_required",
    scope_kind: "workspace",
    title,
    pinned: false,
    status: "active",
    needs_attention: false,
    unread_count: 0,
    last_read_seq: 1,
    latest_event_seq: 1,
    message_count: 1,
    created_at: NOW,
    updated_at: NOW,
    last_message_at: NOW,
  } as unknown as AgentChatSessionSummary;
}

function makeRoom(id: string, title: string): CommsRoomSummary {
  return {
    id,
    org_id: ORG_ID,
    title,
    topic: "",
    kind: "intra_team",
    status: "active",
    created_by_owner: true,
    turn_count: 1,
    turn_limit: 20,
    participants: [],
    message_count: 0,
    active_turn_count: 0,
    created_at: NOW,
    updated_at: NOW,
  };
}

function renderWorkspace(path: string) {
  const state = {
    sessions: [
      makeSession("chat_1", "Plan the rollout"),
      makeSession("chat_2", "Tune the index"),
    ],
    rooms: [
      makeRoom("room_1", "Release sync"),
      makeRoom("room_2", "Incident review"),
    ],
    inboxCount: 0,
  };
  const chatStreams: GlobalChatStreamOptions[] = [];
  const commsStreams: CommsEventsStreamOptions[] = [];
  const closeStream = vi.fn();
  const question = makeQuestion();

  const client = {
    getMeta: vi.fn(async () => ({
      service: "dispatch-server",
      version: "0.1.0",
      api_version: "v1",
      stages: [],
      runtimes: [],
      object_store_backend: "memory",
      oidc_configured: false,
    })),
    getDashboard: vi.fn(async () => ({
      org_id: ORG_ID,
      org_name: "Example Workspace",
      attention: {
        pending_decisions: 0,
        pending_questions: 0,
        blocked_tickets: 0,
        active_holds: 0,
        stopped_tickets: 0,
        stopped_projects: 0,
        total_attention_count: state.inboxCount,
        items: [],
      },
      agent_pulse: {
        total_agents: 1,
        online: 1,
        busy: 0,
        idle: 1,
        offline: 0,
        by_runtime: [],
        active_executions: [],
      },
      active_projects: [],
      products: [],
      agents: [],
      stage_counts: [],
    })),
    listAgentsAndTeams: vi.fn(async () => ({
      org_id: ORG_ID,
      teams: [],
      agents: [AGENT],
    })),
    listInbox: vi.fn(async () => ({
      org_id: ORG_ID,
      pending_count: 0,
      resolved_count: 0,
      cards: [],
    })),
    listHosts: vi.fn(async () => ({ org_id: ORG_ID, hosts: [] })),
    listProducts: vi.fn(async () => ({ org_id: ORG_ID, products: [] })),
    listProjects: vi.fn(async () => ({ org_id: ORG_ID, projects: [] })),
    listTickets: vi.fn(async () => ({ org_id: ORG_ID, tickets: [] })),
    listProviders: vi.fn(async () => ({ org_id: ORG_ID, providers: [] })),
    listChatProviders: vi.fn(async () => ({ providers: [] })),
    listChatSkills: vi.fn(async () => ({ commands: [], skills: [] })),
    listChatSessions: vi.fn(async () => ({
      org_id: ORG_ID,
      sessions: state.sessions,
    })),
    getChatSession: vi.fn(async (id: string) => ({
      session: state.sessions.find((session) => session.id === id)!,
      messages: [],
      turns: [],
      events: [],
      questions: id === "chat_1" ? [question] : [],
      has_more_messages: false,
      context_usage: null,
      sub_agents: [],
    })),
    listChatTurns: vi.fn(async (id: string) => ({
      session_id: id,
      turns: [],
      has_more: false,
    })),
    listChatEvents: vi.fn(async (id: string) => ({
      session_id: id,
      events: [],
      latest_seq: 1,
    })),
    markChatSessionRead: vi.fn(async (id: string) => ({
      session: state.sessions.find((session) => session.id === id)!,
    })),
    openChatSessionStream: vi.fn(() => ({ close: vi.fn() })),
    openGlobalChatStream: vi.fn((options: GlobalChatStreamOptions) => {
      chatStreams.push(options);
      return { close: closeStream };
    }),
    listCommsRooms: vi.fn(async (params: CommsRoomListParams = {}) => ({
      org_id: ORG_ID,
      rooms: state.rooms.filter((room) => room.status === params.status),
    })),
    getCommsRoomDetail: vi.fn(async (id: string) => ({
      room: state.rooms.find((room) => room.id === id)!,
      participants: [],
      messages: [],
      turns: [],
      events: [],
    })),
    openCommsEventsStream: vi.fn((options: CommsEventsStreamOptions) => {
      commsStreams.push(options);
      options.onStateChange?.("open");
      return { close: closeStream };
    }),
  } as unknown as DispatchApiClient;

  const history = createMemoryHistory({ initialEntries: [path] });
  render(<App apiClient={client} history={history} />);

  return {
    client,
    closeStream,
    history,
    state,
    async streamsOpen() {
      await waitFor(() => {
        expect(chatStreams).toHaveLength(1);
        expect(commsStreams).toHaveLength(1);
      });
    },
    /** Reports an unread chat over the live stream alone; the server list is unchanged. */
    emitUnreadChat(sessionId = "chat_2") {
      act(() =>
        chatStreams.at(-1)!.onEvent({
          org_id: ORG_ID,
          session_id: sessionId,
          kind: "session_snapshot",
          needs_attention: true,
          last_read_seq: 1,
          latest_event_seq: 3,
          unread_count: 2,
          timestamp: "2026-12-27T18:05:00Z",
        } as OrgChatStreamEvent),
      );
    },
    /** Changes a session's pending approvals, announced over the live stream alone. */
    emitChatApproval(
      kind: "approval_requested" | "approval_resolved",
      pending: number,
    ) {
      act(() =>
        chatStreams.at(-1)!.onEvent({
          org_id: ORG_ID,
          session_id: "chat_2",
          kind,
          needs_attention: pending > 0,
          pending_approval_count: pending,
          last_read_seq: 1,
          latest_event_seq: 1,
          unread_count: 0,
          timestamp:
            kind === "approval_requested"
              ? "2026-12-27T18:05:00Z"
              : "2026-12-27T18:06:00Z",
        } as OrgChatStreamEvent),
      );
    },
    /** Changes what the server reports for room_2, without telling the page. */
    updateRoom(changes: Partial<CommsRoomSummary>) {
      state.rooms = state.rooms.map((room) =>
        room.id === "room_2" ? { ...room, ...changes } : room,
      );
    },
    emitRoomApproval(
      event_type: "approval_requested" | "approval_resolved",
      payload: Record<string, unknown>,
    ) {
      act(() =>
        commsStreams.at(-1)!.onEvent({
          org_id: ORG_ID,
          room_id: "room_2",
          event_type,
          payload_json: payload,
          created_at: "2026-12-27T18:05:00Z",
        }),
      );
    },
    emitRoomTurn(
      event_type: "turn_failed" | "turn_interrupted" | "turn_cancelled",
      payload: Record<string, unknown> = {},
    ) {
      act(() =>
        commsStreams.at(-1)!.onEvent({
          org_id: ORG_ID,
          room_id: "room_2",
          event_type,
          payload_json: payload,
          created_at: "2026-12-27T18:06:00Z",
        }),
      );
    },
    /** Escalates a room and adds an Inbox item, announced over the live stream. */
    escalateRoom() {
      state.inboxCount += 1;
      state.rooms = state.rooms.map((room) =>
        room.id === "room_2" ? { ...room, status: "needs_owner_input" } : room,
      );
      act(() =>
        commsStreams.at(-1)!.onEvent({
          org_id: ORG_ID,
          room_id: "room_2",
          event_type: "room_escalated",
          payload_json: { room_id: "room_2" },
          created_at: "2026-12-27T18:05:00Z",
        }),
      );
    },
  };
}

function sectionTab(name: "Direct" | "Groups" | "Rooms") {
  return within(
    screen.getByRole("navigation", { name: "Chat workspace sections" }),
  ).getByRole("link", { name: new RegExp(`^${name}`) });
}

const escapeLink = () => screen.getByRole("link", { name: /^Dispatch: back to/ });
const inboxLink = () => screen.getByRole("link", { name: /^Inbox/ });
const primaryNav = () =>
  screen.queryByRole("navigation", { name: "Primary navigation" });
/** The shell's top bar and sidebar, by what each holds. */
const shellChrome = () => ({
  search: screen.queryByLabelText("Global search"),
  quickAdd: screen.queryByRole("button", { name: "+ Quick Add" }),
  aiToggle: screen.queryByRole("button", { name: "AI" }),
  primaryNav: primaryNav(),
  apiStatus: screen.queryByText(/^API (v|offline)/),
});
/**
 * The pane a narrow screen shows. The stylesheet hides the other one and jsdom applies no
 * stylesheet, so the state it reads is the only sign of it here.
 */
const visiblePane = () =>
  document.querySelector("[data-pane]")?.getAttribute("data-pane");

function expectCurrentTab(current: "Direct" | "Groups" | "Rooms") {
  for (const name of ["Direct", "Groups", "Rooms"] as const) {
    if (name === current) {
      expect(sectionTab(name)).toHaveAttribute("aria-current", "page");
    } else {
      expect(sectionTab(name)).not.toHaveAttribute("aria-current");
    }
  }
}

describe("Full-page Chat workspace", () => {
  beforeEach(() => {
    document.title = "Dispatch";
  });

  it.each(["/chat", "/chat?mode=groups", "/comms"])(
    "hides the shell's own chrome on %s",
    async (path) => {
      renderWorkspace(path);
      // The workspace header takes the place of the shell's, inside the page itself.
      expect(
        within(await screen.findByRole("main")).getByRole("navigation", {
          name: "Chat workspace sections",
        }),
      ).toBeInTheDocument();
      expect(shellChrome()).toEqual({
        search: null,
        quickAdd: null,
        aiToggle: null,
        primaryNav: null,
        apiStatus: null,
      });
    },
  );

  it("keeps the shell's own chrome outside Chat", async () => {
    renderWorkspace("/inbox");
    await screen.findByRole("navigation", { name: "Primary navigation" });
    for (const part of Object.values(shellChrome())) {
      expect(part).toBeInTheDocument();
    }
    expect(
      screen.queryByRole("navigation", { name: "Chat workspace sections" }),
    ).toBeNull();
  });

  it("closes the AI panel in the workspace and restores it afterwards", async () => {
    const user = userEvent.setup();
    renderWorkspace("/inbox");
    await user.click(await screen.findByRole("button", { name: "AI" }));
    const aiPanel = () =>
      screen.queryByRole("complementary", { name: "AI Assistant panel" });
    expect(aiPanel()).toBeInTheDocument();

    await user.click(within(primaryNav()!).getByRole("link", { name: /^Chat/ }));
    await screen.findByRole("navigation", { name: "Chat workspace sections" });
    expect(aiPanel()).toBeNull();

    await user.click(escapeLink());
    await waitFor(() => expect(aiPanel()).toBeInTheDocument());
  });

  it("shows one Chat link in the main sidebar, counting chats and rooms together", async () => {
    const shell = renderWorkspace("/dashboard");
    await shell.streamsOpen();
    const nav = within(primaryNav()!);
    expect(nav.queryByRole("link", { name: /Comms|Rooms/ })).toBeNull();
    const chatLink = nav.getByRole("link", { name: /^Chat/ });
    expect(chatLink).toHaveAttribute("href", "/chat");
    expect(chatLink).toHaveTextContent(/^Chat$/);

    shell.emitUnreadChat();
    await waitFor(() => expect(chatLink).toHaveTextContent(/^Chat1$/));
    shell.escalateRoom();
    await waitFor(() => expect(chatLink).toHaveTextContent(/^Chat2$/));
    expect(
      within(chatLink).getByLabelText(
        "2 need attention: 1 in Direct, 1 in Rooms",
      ),
    ).toBeInTheDocument();
  });

  it("keeps both streams open across sections and pages, updating each badge live", async () => {
    const user = userEvent.setup();
    const shell = renderWorkspace("/chat?session=chat_1");
    await shell.streamsOpen();
    expect(sectionTab("Direct")).toHaveTextContent(/^Direct$/);

    shell.emitUnreadChat();
    await waitFor(() =>
      expect(sectionTab("Direct")).toHaveTextContent(/^Direct1$/),
    );
    expect(sectionTab("Rooms")).toHaveTextContent(/^Rooms$/);

    await user.click(sectionTab("Rooms"));
    await screen.findByRole("searchbox", { name: "Search rooms" });
    shell.escalateRoom();
    await waitFor(() => {
      expect(sectionTab("Rooms")).toHaveTextContent(/^Rooms1$/);
      expect(inboxLink()).toHaveTextContent(/^Inbox1$/);
    });
    expect(sectionTab("Direct")).toHaveTextContent(/^Direct1$/);

    await user.click(escapeLink());
    await waitFor(() => expect(primaryNav()).toBeInTheDocument());
    await user.click(within(primaryNav()!).getByRole("link", { name: /^Chat/ }));
    await screen.findByRole("searchbox", { name: "Search threads" });

    expect(shell.client.openGlobalChatStream).toHaveBeenCalledTimes(1);
    expect(shell.client.openCommsEventsStream).toHaveBeenCalledTimes(1);
    expect(shell.closeStream).not.toHaveBeenCalled();
  });

  it.each(["/chat", "/comms"])(
    "returns to the Dashboard after landing directly on %s",
    async (path) => {
      const user = userEvent.setup();
      const { history } = renderWorkspace(path);
      await screen.findByRole("navigation", { name: "Chat workspace sections" });
      expect(escapeLink()).toHaveAttribute("title", "Back to Dashboard");
      await user.click(escapeLink());
      await waitFor(() => expect(history.location.pathname).toBe("/dashboard"));
    },
  );

  it("returns to the last page visited outside Chat, with its filters", async () => {
    const user = userEvent.setup();
    const { history } = renderWorkspace("/board?stage=blocked");
    await waitFor(() => expect(primaryNav()).toBeInTheDocument());
    await user.click(within(primaryNav()!).getByRole("link", { name: /^Chat/ }));
    await screen.findByRole("searchbox", { name: "Search threads" });

    // Moving between sections never becomes the place to return to.
    await user.click(sectionTab("Rooms"));
    await user.click(sectionTab("Direct"));
    expect(escapeLink()).toHaveAttribute("title", "Back to Board");
    expect(escapeLink()).toHaveAttribute("href", "/board?stage=blocked");

    await user.click(inboxLink());
    await waitFor(() => expect(history.location.pathname).toBe("/inbox"));
    await user.click(within(primaryNav()!).getByRole("link", { name: /^Chat/ }));
    await waitFor(() =>
      expect(escapeLink()).toHaveAttribute("title", "Back to Inbox"),
    );
  });

  it("cycles through the sections, keeping the header and its focus and updating the title", async () => {
    const user = userEvent.setup();
    const { history } = renderWorkspace("/chat");
    const nav = await screen.findByRole("navigation", {
      name: "Chat workspace sections",
    });
    expectCurrentTab("Direct");
    expect(document.title).toBe("Chat · Dispatch");
    expect(
      screen.getByText("Direct 1:1 · Private chats with an agent"),
    ).toBeInTheDocument();

    await user.click(sectionTab("Groups"));
    await screen.findByText("Group chats will appear here.");
    expectCurrentTab("Groups");
    expect(sectionTab("Groups")).toHaveFocus();
    expect(history.location.search).toBe("?mode=groups");
    expect(document.title).toBe("Group Chats · Dispatch");
    // Nothing here pretends to be a composer.
    expect(screen.queryByRole("textbox")).toBeNull();

    await user.click(sectionTab("Rooms"));
    await screen.findByRole("searchbox", { name: "Search rooms" });
    expectCurrentTab("Rooms");
    expect(sectionTab("Rooms")).toHaveFocus();
    expect(document.title).toBe("Agent Rooms · Dispatch");

    await user.click(sectionTab("Direct"));
    await screen.findByRole("searchbox", { name: "Search threads" });
    expectCurrentTab("Direct");
    expect(history.location.search).toBe("");
    expect(nav).toBeInTheDocument();

    await user.click(escapeLink());
    await waitFor(() => expect(document.title).toBe("Dispatch"));
  });

  it("starts a Direct chat from Groups", async () => {
    const user = userEvent.setup();
    const { history } = renderWorkspace("/chat?mode=groups");
    await user.click(
      await screen.findByRole("button", { name: "Start a Direct Chat" }),
    );
    const dialog = await screen.findByRole("dialog", {
      name: "New Agent Chat Thread",
    });
    expect(history.location.pathname + history.location.search).toBe("/chat");
    await waitFor(() => expectCurrentTab("Direct"));
    // Filled in once agents load, even if the modal opened first.
    await waitFor(() =>
      expect(within(dialog).getByLabelText("Agent")).toHaveValue(AGENT.id),
    );
    expect(
      within(dialog).getByRole("button", { name: "Start Chat" }),
    ).toBeEnabled();
  });

  it("opens Agent Rooms from Groups", async () => {
    const user = userEvent.setup();
    const { history } = renderWorkspace("/chat?mode=groups");
    await user.click(
      await screen.findByRole("link", { name: "Open Agent Rooms" }),
    );
    await waitFor(() => expect(history.location.pathname).toBe("/comms"));
    expectCurrentTab("Rooms");
  });

  it.each([
    "/chat?session=chat_1&question=q_1",
    "/chat?mode=groups&session=chat_1&question=q_1",
  ])("opens the linked chat in Direct from %s", async (path) => {
    renderWorkspace(path);
    expect(
      await screen.findByRole("heading", { name: "Plan the rollout" }),
    ).toBeInTheDocument();
    expect(await screen.findByText("How should we ship this?")).toBeInTheDocument();
    expectCurrentTab("Direct");
    expect(visiblePane()).toBe("conversation");
  });

  it("follows links to a chat and to a room while Groups is open", async () => {
    const { history } = renderWorkspace("/chat?mode=groups");
    await screen.findByText("Group chats will appear here.");

    act(() => history.push("/chat?session=chat_2"));
    expect(
      await screen.findByRole("heading", { name: "Tune the index" }),
    ).toBeInTheDocument();
    expectCurrentTab("Direct");

    act(() => history.push("/chat?mode=groups"));
    await screen.findByText("Group chats will appear here.");
    act(() => history.push("/comms?room=room_2&question=q_9"));
    expect(
      await screen.findByRole("heading", { name: "Incident review" }),
    ).toBeInTheDocument();
    expectCurrentTab("Rooms");
    expect(visiblePane()).toBe("conversation");
  });

  it("switches between list and chat for narrow screens", async () => {
    const user = userEvent.setup();
    const { history } = renderWorkspace("/chat");
    const row = await screen.findByRole("button", { name: /^Tune the index/ });
    // The first chat is preselected for wide screens, which does not count as opening it.
    await screen.findByRole("heading", { name: "Plan the rollout" });
    expect(visiblePane()).toBe("list");

    await user.click(row);
    expect(visiblePane()).toBe("conversation");
    expect(history.location.search).toBe("?session=chat_2");

    await user.click(
      screen.getByRole("button", { name: "Direct: back to list" }),
    );
    await waitFor(() => expect(visiblePane()).toBe("list"));
    expect(history.location.search).toBe("");
  });

  it("keeps each chat's unsent draft through Back and thread switches", async () => {
    const user = userEvent.setup();
    renderWorkspace("/chat");
    const openChat = async (title: string) => {
      await user.click(
        await screen.findByRole("button", { name: new RegExp(`^${title}`) }),
      );
      await screen.findByRole("heading", { name: title });
      const composer = screen.getByLabelText("Message Lead Engineer");
      await waitFor(() => expect(composer).toBeEnabled());
      return composer;
    };

    await user.type(await openChat("Tune the index"), "Try a partial index");
    await user.click(
      screen.getByRole("button", { name: "Direct: back to list" }),
    );
    await waitFor(() => expect(visiblePane()).toBe("list"));
    // Back preselects the first chat, which must not inherit the draft.
    await screen.findByRole("heading", { name: "Plan the rollout" });
    expect(screen.getByLabelText("Message Lead Engineer")).toHaveValue("");

    expect(await openChat("Tune the index")).toHaveValue("Try a partial index");

    await user.type(await openChat("Plan the rollout"), "Start with staging");
    expect(await openChat("Tune the index")).toHaveValue("Try a partial index");
    expect(await openChat("Plan the rollout")).toHaveValue("Start with staging");
  });

  it("clears a sent draft even when its chat is no longer open", async () => {
    const user = userEvent.setup();
    const { client, state } = renderWorkspace("/chat?session=chat_2");
    let finishSend!: () => void;
    client.createChatTurn = vi.fn(
      () =>
        new Promise((resolve) => {
          finishSend = () =>
            resolve({
              session: state.sessions[1],
              owner_message: {
                id: "msg_sent",
                session_id: "chat_2",
                seq: 2,
                role: "owner",
                content: "Ship it",
                created_at: NOW,
              },
              turn: {
                id: "turn_sent",
                session_id: "chat_2",
                turn_seq: 1,
                status: "completed",
                created_at: NOW,
              },
            } as never);
        }),
    ) as unknown as DispatchApiClient["createChatTurn"];

    await screen.findByRole("heading", { name: "Tune the index" });
    const composer = screen.getByLabelText("Message Lead Engineer");
    await waitFor(() => expect(composer).toBeEnabled());
    await user.type(composer, "Ship it{Enter}");
    await waitFor(() => expect(client.createChatTurn).toHaveBeenCalled());

    await user.click(screen.getByRole("button", { name: /^Plan the rollout/ }));
    await screen.findByRole("heading", { name: "Plan the rollout" });
    await act(async () => finishSend());

    await user.click(screen.getByRole("button", { name: /^Tune the index/ }));
    await screen.findByRole("heading", { name: "Tune the index" });
    expect(screen.getByLabelText("Message Lead Engineer")).toHaveValue("");
  });

  it("opens New Chat as a native modal that Escape closes, returning focus", async () => {
    const user = userEvent.setup();
    const showModal = vi.spyOn(HTMLDialogElement.prototype, "showModal");
    renderWorkspace("/chat");
    const trigger = await screen.findByRole("button", { name: "New Chat" });
    await user.click(trigger);

    const dialog = await screen.findByRole("dialog", {
      name: "New Agent Chat Thread",
    });
    // showModal() is what makes the page behind the dialog inert.
    expect(showModal.mock.contexts).toEqual([dialog]);
    showModal.mockRestore();
    expect(within(dialog).getByLabelText("Agent")).toHaveFocus();

    await user.keyboard("{Escape}");
    expect(screen.queryByRole("dialog")).toBeNull();
    await waitFor(() => expect(trigger).toHaveFocus());
  });

  it("switches between list and room for narrow screens, staying on the list while filtering", async () => {
    const user = userEvent.setup();
    const { history } = renderWorkspace("/comms");
    await screen.findByRole("heading", { name: "Release sync" });
    expect(visiblePane()).toBe("list");

    await user.click(
      screen.getByRole("button", { name: "Focus Active rooms" }),
    );
    await waitFor(() => expect(history.location.search).toBe("?status=active"));
    expect(visiblePane()).toBe("list");

    await user.click(screen.getByRole("button", { name: /^Incident review/ }));
    await waitFor(() => expect(visiblePane()).toBe("conversation"));
    await user.click(
      screen.getByRole("button", { name: "Rooms: back to list" }),
    );
    await waitFor(() => expect(visiblePane()).toBe("list"));
    expect(history.location.search).toBe("?status=active");
  });
});

describe("Pending approvals", () => {
  // Under the 20s poll, so only the stream can explain a change.
  const live = { timeout: 3_000 };
  const chatLink = () =>
    within(primaryNav()!).getByRole("link", { name: /^Chat/ });
  const roomRow = () =>
    screen.getByRole("button", { name: /^Incident review/ });

  it("counts an active room as needing attention, but never a closed one", () => {
    const room = makeRoom("room_1", "Release sync");
    expect(roomNeedsAttention(room)).toBe(false);
    expect(roomNeedsAttention({ ...room, pending_approval_count: 1 })).toBe(true);
    expect(
      roomNeedsAttention({ ...room, status: "closed", pending_approval_count: 1 }),
    ).toBe(false);
  });

  it("lights and clears the sidebar Chat badge for a room, counting the room once", async () => {
    const shell = renderWorkspace("/dashboard");
    await shell.streamsOpen();
    expect(chatLink()).toHaveTextContent(/^Chat$/);

    shell.updateRoom({ pending_approval_count: 2, pending_question_count: 1 });
    shell.emitRoomApproval("approval_requested", { decision_card_id: "card_1" });
    await waitFor(() => expect(chatLink()).toHaveTextContent(/^Chat1$/), live);
    expect(
      within(chatLink()).getByLabelText(/1 in Rooms/),
    ).toBeInTheDocument();

    shell.updateRoom({ pending_approval_count: 0, pending_question_count: 0 });
    shell.emitRoomApproval("approval_resolved", {
      decision_card_id: "card_1",
      approved: true,
    });
    await waitFor(() => expect(chatLink()).toHaveTextContent(/^Chat$/), live);
  });

  it("marks a background room in Needs Input and the Rooms tab until its approval is resolved", async () => {
    const user = userEvent.setup();
    const shell = renderWorkspace("/comms?room=room_1");
    await shell.streamsOpen();
    await screen.findByRole("heading", { name: "Release sync" });
    expect(within(roomRow()).queryByText("Needs approval")).toBeNull();

    shell.updateRoom({ pending_approval_count: 1 });
    shell.emitRoomApproval("approval_requested", { decision_card_id: "card_1" });
    await waitFor(() => {
      expect(sectionTab("Rooms")).toHaveTextContent(/^Rooms1$/);
      expect(within(roomRow()).getByText("Needs approval")).toBeInTheDocument();
    }, live);

    await user.click(
      screen.getByRole("button", { name: /needs input/i }),
    );
    expect(roomRow()).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: /^Release sync/ })).toBeNull();

    // A question on top of the approval does not add a second pill.
    shell.updateRoom({ pending_question_count: 1 });
    shell.emitRoomApproval("approval_requested", { decision_card_id: "card_2" });
    await waitFor(
      () =>
        expect(within(roomRow()).getByText("Needs approval")).toHaveAttribute(
          "title",
          "An approval and a question are waiting for you",
        ),
      live,
    );
    expect(within(roomRow()).queryByText("Needs input")).toBeNull();
    expect(sectionTab("Rooms")).toHaveTextContent(/^Rooms1$/);

    shell.updateRoom({ pending_approval_count: 0, pending_question_count: 0 });
    shell.emitRoomApproval("approval_resolved", {
      decision_card_id: "card_1",
      approved: true,
    });
    await waitFor(() => {
      expect(sectionTab("Rooms")).toHaveTextContent(/^Rooms$/);
      expect(screen.queryByText("Needs approval")).toBeNull();
    }, live);
  });

  it("clears the sidebar Chat badge when a room turn with a pending approval fails abnormally", async () => {
    const shell = renderWorkspace("/dashboard");
    await shell.streamsOpen();
    expect(chatLink()).toHaveTextContent(/^Chat$/);

    shell.updateRoom({ pending_approval_count: 1 });
    shell.emitRoomApproval("approval_requested", { decision_card_id: "card_fail_1" });
    await waitFor(() => expect(chatLink()).toHaveTextContent(/^Chat1$/), live);

    shell.updateRoom({ pending_approval_count: 0 });
    shell.emitRoomTurn("turn_failed", { turn_id: "turn_fail_1" });
    await waitFor(() => expect(chatLink()).toHaveTextContent(/^Chat$/), live);
  });

  it("clears the Rooms tab badge when a room turn with a pending approval is interrupted", async () => {
    const shell = renderWorkspace("/comms?room=room_1");
    await shell.streamsOpen();
    await screen.findByRole("heading", { name: "Release sync" });

    shell.updateRoom({ pending_approval_count: 1 });
    shell.emitRoomApproval("approval_requested", { decision_card_id: "card_int_1" });
    await waitFor(() => {
      expect(sectionTab("Rooms")).toHaveTextContent(/^Rooms1$/);
      expect(within(roomRow()).getByText("Needs approval")).toBeInTheDocument();
    }, live);

    shell.updateRoom({ pending_approval_count: 0 });
    shell.emitRoomTurn("turn_interrupted", { turn_id: "turn_int_1" });
    await waitFor(() => {
      expect(sectionTab("Rooms")).toHaveTextContent(/^Rooms$/);
      expect(screen.queryByText("Needs approval")).toBeNull();
    }, live);
  });

  it("ignores silent auto-approvals, which have no card", async () => {
    const shell = renderWorkspace("/comms?room=room_1");
    await shell.streamsOpen();
    await screen.findByRole("heading", { name: "Release sync" });
    const { mock } = vi.mocked(shell.client.listCommsRooms);
    // Let the refreshes scheduled at boot finish.
    await act(() => new Promise((resolve) => setTimeout(resolve, 400)));
    const before = mock.calls.length;

    shell.emitRoomApproval("approval_resolved", { approved: true });
    shell.emitRoomApproval("approval_resolved", {
      approved: true,
      decision_card_id: "",
    });
    // Longer than the 250ms the refresh is coalesced over.
    await act(() => new Promise((resolve) => setTimeout(resolve, 400)));
    expect(mock.calls.length).toBe(before);
    expect(sectionTab("Rooms")).toHaveTextContent(/^Rooms$/);
    expect(screen.queryByText("Needs approval")).toBeNull();
  });

  it("lights and clears the Direct tab for a chat", async () => {
    const shell = renderWorkspace("/chat?session=chat_1");
    await shell.streamsOpen();
    shell.emitChatApproval("approval_requested", 1);
    await waitFor(() =>
      expect(sectionTab("Direct")).toHaveTextContent(/^Direct1$/),
    );
    shell.emitChatApproval("approval_resolved", 0);
    await waitFor(() =>
      expect(sectionTab("Direct")).toHaveTextContent(/^Direct$/),
    );
  });

  it("lights and clears the sidebar Chat badge for a chat", async () => {
    const shell = renderWorkspace("/dashboard");
    await shell.streamsOpen();
    shell.emitChatApproval("approval_requested", 1);
    await waitFor(() => expect(chatLink()).toHaveTextContent(/^Chat1$/));
    shell.emitChatApproval("approval_resolved", 0);
    await waitFor(() => expect(chatLink()).toHaveTextContent(/^Chat$/));
  });
});

describe("Chat workspace routing rules", () => {
  it("lets any conversation link win over Groups", () => {
    expect(resolveChatMode({})).toBe("direct");
    expect(resolveChatMode({ mode: "direct" })).toBe("direct");
    expect(resolveChatMode({ mode: "groups", bucket: "pinned" })).toBe("groups");
    for (const param of [
      "session",
      "agentId",
      "productId",
      "projectId",
      "ticketId",
      "question",
    ]) {
      expect(resolveChatMode({ mode: "groups", [param]: "x" })).toBe("direct");
    }
  });

  it("only returns to known pages outside Chat", () => {
    expect(returnTargetFor("/agents/", {})).toMatchObject({
      to: "/agents",
      label: "Agents & Teams",
    });
    for (const path of ["/chat", "/comms", "/", "/unknown", "//evil.example", "constructor"]) {
      expect(returnTargetFor(path, {})).toBeNull();
    }
  });
});
