import { createMemoryHistory } from "@tanstack/react-router";
import { act, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import type { DispatchApiClient } from "./api/client";
import { App } from "./App";
import type {
  AgentPulseSummary,
  AgentsTeamsResponse,
  CommsStreamEvent,
  DashboardResponse,
  LiveActivitySummary,
  OrgChatStreamEvent,
  OwnerAgentDetail,
} from "./types";

const NOW = new Date().toISOString();

function makeActivity(
  overrides: Partial<LiveActivitySummary> & Pick<LiveActivitySummary, "kind">,
): LiveActivitySummary {
  return {
    id: `act_${overrides.kind}`,
    title: `${overrides.kind} work`,
    agent_id: "agent_1",
    agent_name: "Ada Builder",
    runtime: "codex",
    status: "running",
    started_at: NOW,
    ...overrides,
  };
}

const TICKET = makeActivity({
  kind: "ticket",
  title: "Build the export job",
  ticket_id: "tkt_1",
  status: "held",
  hold_reason: "Outcome unknown",
});
const CHAT = makeActivity({
  kind: "chat",
  title: "Plan the rollout",
  chat_session_id: "chat_1",
  // A chat about a ticket still opens the chat.
  ticket_id: "tkt_1",
});
const COMMS = makeActivity({
  kind: "comms",
  title: "Release sync",
  comms_room_id: "room_1",
  status: "queued",
});

const LEGACY_EXECUTION = {
  execution_id: "exec_1",
  ticket_id: "tkt_legacy",
  ticket_title: "Legacy ticket run",
  project_id: "proj_1",
  agent_id: "agent_1",
  agent_name: "Ada Builder",
  runtime: "codex",
  outcome: "running",
  started_at: NOW,
} as const;

function makeAgent(overrides: Partial<OwnerAgentDetail>): OwnerAgentDetail {
  return {
    id: "agent_1",
    org_id: "org_demo",
    team_id: "team_1",
    team_name: "Core",
    name: "Ada Builder",
    role: "engineer",
    runtime: "codex",
    direct_report_ids: [],
    status: "active",
    presence: "busy",
    credential_grants: [],
    execution_permissions: [],
    tokens: [],
    ...overrides,
  };
}

function renderApp(
  path: string,
  {
    pulse = {},
    agents = [],
    dashboardGate,
    agentsGate,
  }: {
    pulse?: Partial<AgentPulseSummary>;
    agents?: OwnerAgentDetail[];
    /** Holds back every answer that names the org, apart from the room lists. */
    dashboardGate?: Promise<void>;
    /** Holds back the agent roster. */
    agentsGate?: Promise<void>;
  } = {},
) {
  const dashboard: DashboardResponse = {
    org_id: "org_demo",
    org_name: "Acme",
    attention: {
      pending_decisions: 0,
      pending_questions: 0,
      blocked_tickets: 0,
      active_holds: 0,
      stopped_tickets: 0,
      stopped_projects: 0,
      total_attention_count: 0,
      items: [],
    },
    agent_pulse: {
      total_agents: 3,
      online: 3,
      busy: 1,
      idle: 2,
      offline: 0,
      by_runtime: [],
      active_executions: [],
      ...pulse,
    },
    active_projects: [],
    products: [],
    agents: [],
    stage_counts: [],
  };
  const roster: AgentsTeamsResponse = {
    org_id: "org_demo",
    teams: [
      {
        id: "team_1",
        org_id: "org_demo",
        name: "Core",
        key: "CORE",
        agent_count: agents.length,
      },
    ],
    agents,
  };
  const stubs: Partial<DispatchApiClient> = {
    getDashboard: vi.fn(async () => {
      await dashboardGate;
      return dashboard;
    }),
    listChatSessions: vi.fn(async () => {
      await dashboardGate;
      return { org_id: "org_demo", sessions: [] };
    }),
    listAgentsAndTeams: vi.fn(async () => {
      await agentsGate;
      return roster;
    }),
    listCommsRooms: vi.fn(async () => ({ org_id: "org_demo", rooms: [] })),
    openGlobalChatStream: vi.fn(() => ({ close: vi.fn() })),
    openCommsEventsStream: vi.fn(() => ({ close: vi.fn() })),
    openChatSessionStream: vi.fn(() => ({ close: vi.fn() })),
  };
  // Anything the pages under test do not need stays loading.
  const client = new Proxy(stubs, {
    get: (target, key) =>
      target[key as keyof DispatchApiClient] ?? (() => new Promise(() => {})),
  }) as DispatchApiClient;
  const history = createMemoryHistory({ initialEntries: [path] });
  render(<App apiClient={client} history={history} />);
  return {
    client,
    history,
    emitChat(kind: string, sessionId = "chat_1") {
      act(() =>
        vi.mocked(client.openGlobalChatStream).mock.lastCall![0].onEvent({
          org_id: "org_demo",
          session_id: sessionId,
          kind,
          latest_event_seq: 1,
          last_read_seq: 1,
          needs_attention: false,
          timestamp: NOW,
        } satisfies OrgChatStreamEvent),
      );
    },
    emitComms(
      event_type: string,
      room_id = "room_1",
      payload_json: Record<string, unknown> = {},
    ) {
      act(() =>
        vi.mocked(client.openCommsEventsStream).mock.lastCall![0].onEvent({
          org_id: "org_demo",
          room_id,
          event_type,
          payload_json,
          created_at: NOW,
        } satisfies CommsStreamEvent),
      );
    },
  };
}

type Shell = ReturnType<typeof renderApp>;

function emitRoomSnapshot(shell: Shell, id: string) {
  shell.emitComms("room_snapshot", id, {
    room: { id, title: "Room", status: "active", participants: [] },
  });
}

describe("Dashboard Running Now", () => {
  const pulseRegion = () => screen.findByRole("region", { name: "Agent Pulse" });
  // The live dot is aria-hidden="true", so only its class and the pill's tone show whether
  // anything counts as active.
  const liveDot = (pill: HTMLElement) =>
    pill.querySelector(".dash-live-pill-dot");

  it.each([
    [TICKET, "Ticket", "Held", "/board", { ticket: "tkt_1" }],
    [CHAT, "Chat", "<1m", "/chat", { session: "chat_1" }],
    [COMMS, "Comms", "Queued", "/comms", { room: "room_1" }],
  ] as const)(
    "shows $kind work with its source and status, and opens it",
    async (activity, source, status, pathname, search) => {
      const { history } = renderApp("/dashboard", {
        pulse: { active_activities: [TICKET, CHAT, COMMS] },
      });
      const pulse = await pulseRegion();
      const pill = within(pulse).getByText("1 running · 1 queued · 1 held");
      expect(liveDot(pill)).not.toBeNull();

      const items = within(pulse).getAllByRole("listitem");
      expect(items).toHaveLength(3);
      const card = within(pulse).getByRole("button", {
        name: new RegExp(activity.title),
      });
      // Every activity is its own list item, in the order the server sent them.
      expect(items.findIndex((item) => item.contains(card))).toBe(
        ([TICKET, CHAT, COMMS] as unknown[]).indexOf(activity),
      );
      expect(within(card).getByText(source)).toBeInTheDocument();
      expect(within(card).getByText(new RegExp(`^${status}`))).toBeInTheDocument();
      expect(within(card).getByText("Ada Builder")).toBeInTheDocument();
      expect(within(card).getByText("Codex")).toBeInTheDocument();

      await userEvent.setup().click(card);
      await waitFor(() => expect(history.location.pathname).toBe(pathname));
      expect(history.location.search).toBe(
        `?${new URLSearchParams(search).toString()}`,
      );
    },
  );

  it("falls back to ticket executions when the server sends no activities", async () => {
    renderApp("/dashboard", {
      pulse: { active_executions: [LEGACY_EXECUTION] },
    });
    const card = await within(await pulseRegion()).findByRole("listitem");
    expect(card).toHaveTextContent("Legacy ticket run");
    expect(within(card).getByText("Ticket")).toBeInTheDocument();
  });

  it("stays idle when nothing is active", async () => {
    renderApp("/dashboard", { pulse: { active_activities: [] } });
    const pulse = await pulseRegion();
    expect(within(pulse).getByText("All agents are idle")).toBeInTheDocument();
    expect(within(pulse).getByText("All idle")).toBeInTheDocument();
  });

  it("does not call an activity that is only queued running", async () => {
    renderApp("/dashboard", { pulse: { active_activities: [COMMS] } });
    const pulse = await pulseRegion();
    const pill = within(pulse).getByText("1 queued");
    expect(pill).not.toHaveClass("tone-running");
    expect(liveDot(pill)).toBeNull();
    const item = within(pulse).getByRole("listitem");
    expect(within(item).getByText(/^Queued/)).toBeInTheDocument();
    expect(item).not.toHaveTextContent(/running|started/i);
  });

  it("counts stopping activities as live, apart from queued ones", async () => {
    renderApp("/dashboard", {
      pulse: {
        active_activities: [
          makeActivity({ kind: "ticket", status: "stopping" }),
          COMMS,
        ],
      },
    });
    const pulse = await pulseRegion();
    const pill = within(pulse).getByText("1 stopping · 1 queued");
    expect(pill).toHaveClass("tone-running");
    expect(liveDot(pill)).not.toBeNull();
    const [stopping, queued] = within(pulse).getAllByRole("listitem");
    expect(within(stopping!).getByText(/^Stopping/)).toBeInTheDocument();
    expect(within(queued!).getByText(/^Queued/)).toBeInTheDocument();
  });
});

describe("Agents & Teams activity row", () => {
  it.each([
    [{ active_activity: CHAT }, /Chat · Plan the rollout/, "/chat?session=chat_1"],
    [{ active_activity: COMMS }, /Comms · Release sync/, "/comms?room=room_1"],
    [
      { active_activity: TICKET },
      /Ticket · Build the export job/,
      "/board?ticket=tkt_1",
    ],
    [
      { active_execution: LEGACY_EXECUTION },
      /Ticket · Legacy ticket run/,
      "/board?ticket=tkt_legacy",
    ],
  ] as const)("names what a busy agent is doing and opens it (%#)", async (agent, label, href) => {
    const { history } = renderApp("/agents", { agents: [makeAgent(agent)] });
    const card = await screen.findByRole("article", {
      name: "Agent Ada Builder",
    });
    // A held ticket is shown over the agent's own presence.
    const isHeld = "active_activity" in agent && agent.active_activity === TICKET;
    expect(
      within(card).getByText(isHeld ? "Hold" : "Busy"),
    ).toBeInTheDocument();
    expect(within(card).queryByText(isHeld ? "Busy" : "Hold")).toBeNull();

    await userEvent
      .setup()
      .click(within(card).getByRole("button", { name: label }));
    await waitFor(() =>
      expect(history.location.pathname + history.location.search).toBe(href),
    );
  });

  it.each([
    ["busy", "Busy"],
    ["idle", "Idle"],
    ["offline", "Offline"],
  ] as const)("labels the card of an agent that is %s", async (presence, label) => {
    renderApp("/agents", { agents: [makeAgent({ presence })] });
    const card = await screen.findByRole("article", {
      name: "Agent Ada Builder",
    });
    expect(
      within(card)
        .getAllByText(/^(Busy|Idle|Offline|Hold)$/)
        .map((badge) => badge.textContent),
    ).toEqual([label]);
  });

  it("shows no activity row on an idle agent", async () => {
    renderApp("/agents", { agents: [makeAgent({ presence: "idle" })] });
    const card = await screen.findByRole("article", {
      name: "Agent Ada Builder",
    });
    expect(
      within(card).queryByRole("button", { name: /Ticket|Comms|Chat ·/ }),
    ).not.toBeInTheDocument();
  });
});

describe("Live presence over SSE", () => {
  /** Outlasts every debounced refresh, including one that another refresh would start. */
  const settleRefreshes = () =>
    act(() => new Promise((resolve) => setTimeout(resolve, 700)));

  async function openShell() {
    const shell = renderApp("/agents", { agents: [makeAgent({})] });
    const { client } = shell;
    await screen.findByRole("article", { name: "Agent Ada Builder" });
    await waitFor(() => {
      expect(client.openGlobalChatStream).toHaveBeenCalled();
      expect(client.openCommsEventsStream).toHaveBeenCalled();
    });
    const calls = () => ({
      dashboard: vi.mocked(client.getDashboard).mock.calls.length,
      agents: vi.mocked(client.listAgentsAndTeams).mock.calls.length,
      rooms: vi.mocked(client.listCommsRooms).mock.calls.length,
    });
    return { ...shell, calls };
  }

  it.each([
    ...[
      "turn_queued",
      "turn_started",
      "turn_running",
      "turn_completed",
      "turn_failed",
      "turn_interrupted",
    ].map((kind) => ["chat", kind] as const),
    ...[
      "turn_queued",
      "turn_started",
      "turn_completed",
      "turn_failed",
      "turn_interrupted",
      "turn_cancelled",
    ].map((kind) => ["comms", kind] as const),
  ])("refreshes both presence views once for a burst of %s %s", async (stream, kind) => {
    const shell = await openShell();
    const before = shell.calls();
    for (let i = 0; i < 3; i += 1) {
      if (stream === "chat") shell.emitChat(kind);
      else shell.emitComms(kind);
    }
    expect(shell.calls()).toEqual(before);
    await waitFor(() =>
      expect(shell.calls()).toMatchObject({
        dashboard: before.dashboard + 1,
        agents: before.agents + 1,
      }),
    );
  });

  it.each([
    [
      "a message that queues turns",
      "message_posted",
      { message: { mentioned_agent_ids: ["agent_1"] } },
    ],
    ["a closed room", "room_closed", { cancelled_queued_turns: 1 }],
    ["a paused room", "room_paused", {}],
    ["a resumed room", "room_resumed", {}],
    ["a continued room", "room_continued", {}],
    ["an escalated room", "room_escalated", {}],
    ["a requested question", "question_requested", {}],
  ])("refreshes both presence views once for %s", async (_, kind, payload) => {
    const shell = await openShell();
    const before = shell.calls();
    shell.emitComms(kind, "room_1", payload);
    await settleRefreshes();
    expect(shell.calls()).toMatchObject({
      dashboard: before.dashboard + 1,
      agents: before.agents + 1,
    });
  });

  it("does not refresh for a message without mentions", async () => {
    const shell = await openShell();
    const before = shell.calls();
    shell.emitComms("message_posted", "room_1", {
      message: { mentioned_agent_ids: [] },
    });
    shell.emitComms("message_posted", "room_1", { message: {} });
    await settleRefreshes();
    expect(shell.calls()).toEqual(before);
  });

  it("fetches the dashboard once when both streams reconnect", async () => {
    const shell = await openShell();
    const { openGlobalChatStream, openCommsEventsStream } = shell.client;
    const before = shell.calls();
    act(() => {
      for (const open of [openGlobalChatStream, openCommsEventsStream]) {
        const { onStateChange } = vi.mocked(open).mock.lastCall![0];
        onStateChange?.("reconnecting");
        onStateChange?.("open");
      }
    });
    await settleRefreshes();
    expect(shell.calls()).toMatchObject({
      dashboard: before.dashboard + 1,
      agents: before.agents + 1,
    });
  });

  it("fetches the dashboard once when comms recovers from lag", async () => {
    const shell = await openShell();
    emitRoomSnapshot(shell, "room_1");
    emitRoomSnapshot(shell, "room_2");
    const before = shell.calls();
    emitRoomSnapshot(shell, "room_1");
    emitRoomSnapshot(shell, "room_2");
    await settleRefreshes();
    expect(shell.calls()).toMatchObject({
      dashboard: before.dashboard + 1,
      agents: before.agents + 1,
    });
  });

  it("fetches again after a first load that a turn event overtook", async () => {
    let openGate!: () => void;
    const gate = new Promise<void>((resolve) => {
      openGate = resolve;
    });
    const shell = renderApp("/agents", {
      agents: [makeAgent({})],
      dashboardGate: gate,
      agentsGate: gate,
    });
    const { getDashboard, listAgentsAndTeams, openCommsEventsStream } =
      shell.client;
    await waitFor(() => expect(openCommsEventsStream).toHaveBeenCalled());
    shell.emitComms("turn_started");
    await settleRefreshes();
    expect(getDashboard).toHaveBeenCalledTimes(1);
    expect(listAgentsAndTeams).toHaveBeenCalledTimes(1);

    await act(async () => openGate());
    await screen.findByRole("article", { name: "Agent Ada Builder" });
    await settleRefreshes();
    expect(getDashboard).toHaveBeenCalledTimes(2);
    expect(listAgentsAndTeams).toHaveBeenCalledTimes(2);
  });

  it("refreshes after comms lag that first reports a room created meanwhile", async () => {
    const shell = await openShell();
    emitRoomSnapshot(shell, "room_1");
    shell.emitComms("message_posted", "room_1");
    const before = shell.calls();
    emitRoomSnapshot(shell, "room_new");
    await waitFor(() => {
      expect(shell.calls().rooms).toBeGreaterThan(before.rooms);
      expect(shell.calls().dashboard).toBeGreaterThan(before.dashboard);
      expect(shell.calls().agents).toBeGreaterThan(before.agents);
    });
  });

  it("refreshes after chat lag but not for the greeting", async () => {
    const shell = await openShell();
    const before = shell.calls().agents;
    shell.emitChat("session_snapshot", "chat_1");
    shell.emitChat("session_snapshot", "chat_2");
    await act(() => new Promise((resolve) => setTimeout(resolve, 400)));
    expect(shell.calls().agents).toBe(before);

    shell.emitChat("session_snapshot", "chat_1");
    await waitFor(() => expect(shell.calls().agents).toBe(before + 1));
  });

  it("keeps a refresh scheduled before the org resolves at boot", async () => {
    let openGate!: () => void;
    const shell = renderApp("/agents", {
      dashboardGate: new Promise((resolve) => {
        openGate = resolve;
      }),
    });
    await waitFor(() =>
      expect(shell.client.openCommsEventsStream).toHaveBeenCalled(),
    );
    const listRooms = vi.mocked(shell.client.listCommsRooms);
    const before = listRooms.mock.calls.length;
    shell.emitComms("room_created", "room_new");
    await act(async () => openGate());
    await screen.findByText("Acme");
    expect(listRooms.mock.calls.length).toBe(before);

    await waitFor(() =>
      expect(listRooms.mock.calls.length).toBeGreaterThan(before),
    );
  });
});
