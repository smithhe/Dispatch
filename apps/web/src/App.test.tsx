import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { createMemoryHistory } from "@tanstack/react-router";
import {
  fireEvent,
  render,
  screen,
  waitFor,
  within,
} from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import type { DispatchApiClient } from "./api/client";
import { WorkspaceApiProvider } from "./api/workspace";
import { App } from "./App";
import { TicketDetailPane } from "./components/TicketDetailPane";
import type {
  DashboardResponse,
  OwnerTicketDetailResponse,
  OwnerTicketSummary,
  SavedViewItem,
} from "./types";

function createMockClient() {
  const now = "2026-12-13T18:00:00Z";

  let tickets: OwnerTicketSummary[] = [
    {
      id: "tkt_active_1",
      org_id: "org_demo",
      project_id: "proj_core",
      goal_id: "goal_1",
      goal_title: "Ship Kanban Workspace",
      assigned_agent_id: "agent_codex",
      assigned_agent_name: "Codex Builder",
      assigned_agent_runtime: "codex",
      title: "Build owner workspace API",
      description: "Implement endpoints for Dashboard and Board",
      kind: "code",
      stage: "in_progress",
      stopped: false,
      active_execution_outcome: "running",
      pending_question_count: 1,
      child_ticket_count: 0,
      created_at: now,
      updated_at: now,
    },
    {
      id: "tkt_blocked_1",
      org_id: "org_demo",
      project_id: "proj_core",
      goal_id: "goal_1",
      goal_title: "Ship Kanban Workspace",
      assigned_agent_id: "agent_cursor",
      assigned_agent_name: "CursorCloud Reviewer",
      assigned_agent_runtime: "cursor_cloud",
      title: "Verify OIDC callback origins",
      description: "Confirm strict allowlist configuration",
      kind: "code",
      stage: "blocked",
      blocker: {
        reason: "Awaiting OIDC redirect approval",
        owner: "owner",
        next_action: "Approve callback URI in Inbox",
        prior_stage: "ready",
      },
      stopped: false,
      pending_question_count: 0,
      child_ticket_count: 0,
      created_at: now,
      updated_at: now,
    },
  ];

  let savedViews: SavedViewItem[] = [
    {
      id: "view_blocked",
      org_id: "org_demo",
      name: "Blocked Triage",
      layout: "board",
      filters: { blocked_only: true },
      created_at: now,
      updated_at: now,
    },
  ];

  const dashboard: DashboardResponse = {
    org_id: "org_demo",
    org_name: "Demo Org",
    attention: {
      total_attention_count: 2,
      blocked_tickets: 1,
      pending_decisions: 1,
      pending_questions: 0,
      active_holds: 0,
      stopped_tickets: 0,
      stopped_goals: 0,
      items: [
        {
          id: "blocked:tkt_blocked_1",
          kind: "blocked_ticket",
          severity: "high",
          title: "Verify OIDC callback origins",
          summary:
            "Awaiting OIDC redirect approval — Owner: owner · Next: Approve callback URI in Inbox",
          project_id: "proj_core",
          goal_id: "goal_1",
          ticket_id: "tkt_blocked_1",
        },
      ],
    },
    agent_pulse: {
      total_agents: 3,
      online: 2,
      busy: 1,
      idle: 1,
      offline: 1,
      by_runtime: [
        { runtime: "codex", total: 1, online: 1, busy: 1, idle: 0, offline: 0 },
        {
          runtime: "cursor_cloud",
          total: 1,
          online: 1,
          busy: 0,
          idle: 1,
          offline: 0,
        },
        {
          runtime: "antigravity",
          total: 1,
          online: 0,
          busy: 0,
          idle: 0,
          offline: 1,
        },
      ],
      active_executions: [
        {
          execution_id: "exec_1",
          ticket_id: "tkt_active_1",
          ticket_title: "Build owner workspace API",
          goal_id: "goal_1",
          agent_id: "agent_codex",
          agent_name: "Codex Builder",
          runtime: "codex",
          outcome: "running",
          started_at: now,
        },
      ],
    },
    active_goals: [
      {
        id: "goal_1",
        project_id: "proj_core",
        title: "Ship Kanban Workspace",
        description: "End-to-end Atlas workspace",
        status: "active",
        usage: { active_secs: 5400, attempts: 5, review_rounds: 1 },
        guardrails: {
          max_active_secs: 14400,
          max_attempts: 15,
          max_review_rounds: 3,
        },
        guardrail_status: { status: "within_allowance" },
        total_tickets: 2,
        done_tickets: 0,
        blocked_tickets: 1,
        in_progress_tickets: 1,
        stopped: false,
        updated_at: now,
      },
    ],
    stage_counts: [
      { stage: "backlog", count: 0 },
      { stage: "ready", count: 0 },
      { stage: "in_progress", count: 1 },
      { stage: "blocked", count: 1 },
      { stage: "in_review", count: 0 },
      { stage: "done", count: 0 },
    ],
    projects: [
      {
        project_id: "proj_core",
        allowed_repositories: ["acme/dispatch"],
        execution_guardrails: {
          stall_timeout_secs: 900,
          soft_checkpoint_secs: 2700,
          hard_ceiling_secs: 3600,
        },
        goal_guardrails: {
          max_active_secs: 14400,
          max_attempts: 15,
          max_review_rounds: 3,
        },
        goal_count: 1,
        ticket_count: 2,
      },
    ],
    agents: [
      {
        id: "agent_codex",
        name: "Codex Builder",
        role: "engineer",
        runtime: "codex",
        status: "active",
        presence: "busy",
        active_ticket_id: "tkt_active_1",
      },
      {
        id: "agent_cursor",
        name: "CursorCloud Reviewer",
        role: "reviewer",
        runtime: "cursor_cloud",
        status: "active",
        presence: "idle",
      },
      {
        id: "agent_antigravity",
        name: "Antigravity Planner",
        role: "architect",
        runtime: "antigravity",
        status: "paused",
        presence: "offline",
      },
    ],
  };

  const transitionTicketStage = vi.fn<DispatchApiClient["transitionTicketStage"]>(
    async (ticketId, body) => {
      const idx = tickets.findIndex((t) => t.id === ticketId);
      const current = tickets[idx]!;
      const nextStage =
        body.target_stage ?? current.blocker?.prior_stage ?? current.stage;
      const updated: OwnerTicketSummary = {
        ...current,
        stage: nextStage,
        blocker:
          nextStage === "blocked" && body.blocker
            ? {
                ...body.blocker,
                prior_stage: current.stage,
              }
            : undefined,
      };
      tickets = tickets.map((t) => (t.id === ticketId ? updated : t));
      return updated;
    },
  );

  const stopTicket = vi.fn<DispatchApiClient["stopTicket"]>(
    async (ticketId, body) => {
      tickets = tickets.map((t) =>
        t.id === ticketId ? { ...t, stopped: true } : t,
      );
      return {
        ticket_id: ticketId,
        scope: "ticket",
        reason: body?.reason ?? "Stopped by owner",
        affected_executions: 1,
        stopped_at: now,
      };
    },
  );

  const createTicket = vi.fn<DispatchApiClient["createTicket"]>(
    async (body) => {
      const created: OwnerTicketSummary = {
        id: "tkt_new_99",
        org_id: "org_demo",
        project_id: body.project_id,
        goal_id: body.goal_id,
        goal_title: "Ship Kanban Workspace",
        title: body.title,
        description: body.description ?? "",
        kind: body.kind ?? "code",
        stage: body.stage ?? "backlog",
        stopped: false,
        pending_question_count: 0,
        child_ticket_count: 0,
        created_at: now,
        updated_at: now,
      };
      tickets = [created, ...tickets];
      return created;
    },
  );

  const client: DispatchApiClient = {
    getHealth: vi.fn(async () => ({
      status: "ok",
      service: "dispatch-server",
      version: "0.1.0",
    })),
    getMeta: vi.fn<DispatchApiClient["getMeta"]>(async () => ({
      service: "dispatch-server",
      version: "0.1.0",
      stages: [
        "backlog",
        "ready",
        "in_progress",
        "blocked",
        "in_review",
        "done",
      ],
      runtimes: ["codex", "cursor_cloud", "antigravity"],
      oidc_configured: true,
      object_store_backend: "s3",
      log_retention_days: 30,
      execution_guardrails: {
        stall_timeout_secs: 90,
        soft_checkpoint_secs: 2700,
        hard_ceiling_secs: 3600,
      },
      goal_guardrails: {
        max_active_secs: 14400,
        max_attempts: 15,
        max_review_rounds: 3,
      },
    })),
    getAuthMe: vi.fn(),
    getCsrfToken: vi.fn(),
    logout: vi.fn(),
    startDesktopLogin: vi.fn(),
    exchangeDesktopCode: vi.fn(),
    issueWorkerToken: vi.fn(),
    revokeWorkerToken: vi.fn(),
    getWorkerMe: vi.fn(),
    getDashboard: vi.fn(async () => dashboard),
    listTickets: vi.fn(async (params) => {
      const filtered = tickets.filter((t) => {
        if (params?.blocked_only && t.stage !== "blocked") return false;
        if (params?.stage && t.stage !== params.stage) return false;
        if (params?.q) {
          const needle = params.q.toLowerCase();
          if (!t.title.toLowerCase().includes(needle)) return false;
        }
        return true;
      });
      return {
        org_id: "org_demo",
        tickets: filtered,
        stage_counts: dashboard.stage_counts,
        total: filtered.length,
      };
    }),
    createTicket,
    getTicketDetail: vi.fn(async (ticketId): Promise<OwnerTicketDetailResponse> => {
      const found = tickets.find((t) => t.id === ticketId) ?? tickets[0]!;
      return {
        ticket: found,
        executions: [
          {
            execution_id: "exec_1",
            agent_id: "agent_codex",
            agent_name: "Codex Builder",
            runtime: "codex",
            outcome: found.stopped ? "cancelling" : "running",
            started_at: now,
            updated_at: now,
          },
        ],
        pending_questions: [],
        review_gates: [],
        stop_controls: found.stopped
          ? [{ scope: "ticket", target_id: found.id, reason: "Stopped by owner" }]
          : [],
        child_tickets: [],
      };
    }),
    updateTicket: vi.fn(async (ticketId, body) => {
      const found = tickets.find((t) => t.id === ticketId)!;
      const updated = {
        ...found,
        title: body.title ?? found.title,
        description: body.description ?? found.description,
      };
      tickets = tickets.map((t) => (t.id === ticketId ? updated : t));
      return updated;
    }),
    transitionTicketStage,
    stopTicket,
    searchWorkspace: vi.fn(async (params) => ({
      org_id: "org_demo",
      query: params.q,
      tickets: tickets
        .filter((t) => t.title.toLowerCase().includes(params.q.toLowerCase()))
        .map((t) => ({
          id: t.id,
          project_id: t.project_id,
          goal_id: t.goal_id,
          title: t.title,
          stage: t.stage,
          kind: t.kind,
        })),
      goals: [],
      projects: [],
      agents: [],
    })),
    listSavedViews: vi.fn(async () => ({
      org_id: "org_demo",
      views: savedViews,
    })),
    createSavedView: vi.fn(async (body) => {
      const item: SavedViewItem = {
        id: "view_created_1",
        org_id: "org_demo",
        name: body.name,
        layout: body.layout ?? "board",
        filters: body.filters ?? { blocked_only: false },
        created_at: now,
        updated_at: now,
      };
      savedViews = [...savedViews, item];
      return item;
    }),
    deleteSavedView: vi.fn(async (viewId) => {
      savedViews = savedViews.filter((v) => v.id !== viewId);
      return { view_id: viewId, deleted: true };
    }),
  };

  return { client, transitionTicketStage, stopTicket, createTicket };
}

describe("Atlas Shell, Dashboard, and 6-Column Kanban Board", () => {
  it("renders Dashboard with Attention Required, 3-runtime Agent Pulse, Active Goals guardrails, and clean AI drawer metadata", async () => {
    const { client } = createMockClient();
    const history = createMemoryHistory({ initialEntries: ["/dashboard"] });

    render(<App apiClient={client} history={history} />);

    // Primary navigation landmarks & a11y attributes
    expect(
      await screen.findByRole("navigation", { name: "Primary navigation" }),
    ).toBeInTheDocument();

    // Dashboard sections
    const attention = await screen.findByRole("region", {
      name: "Attention Required",
    });
    expect(
      within(attention).getByText("Verify OIDC callback origins"),
    ).toBeInTheDocument();
    expect(
      within(attention).getByText("Showing 1 of 2 attention items."),
    ).toBeInTheDocument();

    const pulse = screen.getByRole("region", { name: "Agent Pulse" });
    expect(within(pulse).getByText("Codex")).toBeInTheDocument();
    expect(within(pulse).getByText("CursorCloud")).toBeInTheDocument();
    expect(within(pulse).getByText("Antigravity")).toBeInTheDocument();

    const goals = screen.getByRole("region", { name: "Active Goals" });
    expect(within(goals).getByText("Ship Kanban Workspace")).toBeInTheDocument();
    expect(within(goals).getByText("1h 30m / 4h")).toBeInTheDocument();
    expect(within(goals).getByText("5 / 15")).toBeInTheDocument();
    expect(within(goals).getByText("1 / 3")).toBeInTheDocument();

    // AI drawer renders cleanly formatted fractional guardrail minutes (90s -> 1m 30s)
    // and resizer has aria-controls & aria-valuetext
    const resizer = screen.getByRole("separator", { name: "Resize AI panel" });
    expect(resizer).toHaveAttribute("aria-controls", "ai-assistant-drawer");
    expect(resizer.getAttribute("aria-valuetext")).toMatch(/\d+ pixels/);
    expect(await screen.findByText(/1m 30s stall/)).toBeInTheDocument();
  });

  it("renders 6-column Board with prominent Blocked metadata, Board/List toggle, blocking prompt, and Detail Pane Stop Ticket", async () => {
    const user = userEvent.setup();
    const { client, transitionTicketStage, stopTicket } = createMockClient();
    const history = createMemoryHistory({ initialEntries: ["/board"] });

    render(<App apiClient={client} history={history} />);

    const board = await screen.findByRole("region", { name: "Kanban board" });
    for (const colLabel of [
      "Backlog",
      "Ready",
      "In Progress",
      "Blocked",
      "In Review",
      "Done",
    ]) {
      expect(within(board).getByText(colLabel)).toBeInTheDocument();
    }

    // Blocked card prominently renders reason, owner, next action
    expect(
      await screen.findByText("Awaiting OIDC redirect approval"),
    ).toBeInTheDocument();
    expect(
      screen.getByText("Approve callback URI in Inbox"),
    ).toBeInTheDocument();

    // Moving an active card to Blocked prompts for blocker metadata
    const stageSelect = screen.getByLabelText(
      "Move stage for Build owner workspace API",
    );
    await user.selectOptions(stageSelect, "blocked");

    const blockDialog = await screen.findByRole("dialog");
    await user.type(
      within(blockDialog).getByLabelText("Blocker Reason"),
      "Waiting on DB review",
    );
    await user.type(
      within(blockDialog).getByLabelText("Next Action"),
      "Ping reviewer",
    );
    await user.click(
      within(blockDialog).getByRole("button", { name: "Confirm Blocked" }),
    );

    await waitFor(() => {
      expect(transitionTicketStage).toHaveBeenCalledWith(
        "tkt_active_1",
        expect.objectContaining({
          target_stage: "blocked",
          blocker: {
            reason: "Waiting on DB review",
            owner: "owner",
            next_action: "Ping reviewer",
          },
        }),
      );
    });

    // Toggle to List view
    await user.click(screen.getByRole("button", { name: "List" }));
    expect(
      await screen.findByRole("region", { name: "Ticket list view" }),
    ).toBeInTheDocument();

    // Open ticket detail pane and trigger Stop Ticket
    await user.click(
      screen.getByRole("button", { name: "Build owner workspace API" }),
    );
    const detailPane = await screen.findByRole("complementary", {
      name: "Ticket detail pane",
    });
    await user.click(
      within(detailPane).getByRole("button", { name: "Stop Ticket" }),
    );
    const stopDialog = await screen.findByRole("dialog");
    await user.click(
      within(stopDialog).getByRole("button", { name: "Stop Ticket" }),
    );

    await waitFor(() => {
      expect(stopTicket).toHaveBeenCalledWith(
        "tkt_active_1",
        expect.objectContaining({ reason: "Stopped by owner from workspace" }),
      );
    });
  });

  it("supports mobile overlay AI drawer Escape dismissal and Quick Add modal", async () => {
    const user = userEvent.setup();
    const { client, createTicket } = createMockClient();
    const history = createMemoryHistory({ initialEntries: ["/board"] });

    // Simulate mobile width <= 900px and restore afterwards so later tests keep desktop viewport
    const originalInnerWidth = window.innerWidth;
    Object.defineProperty(window, "innerWidth", {
      writable: true,
      configurable: true,
      value: 390,
    });

    try {
      render(<App apiClient={client} history={history} />);

      // Wait for shell to mount, then verify AI drawer starts closed on <= 900px viewports
      const aiToggle = await screen.findByRole("button", { name: /AI/ });
      expect(
        screen.queryByRole("complementary", { name: "AI Assistant panel" }),
      ).not.toBeInTheDocument();

      // Open AI drawer, verify scrim exists, then dismiss via Escape
      await user.click(aiToggle);
      expect(
        await screen.findByRole("complementary", { name: "AI Assistant panel" }),
      ).toBeInTheDocument();
      expect(screen.getByTestId("ai-overlay-scrim")).toBeInTheDocument();

      await user.keyboard("{Escape}");
      await waitFor(() => {
        expect(
          screen.queryByRole("complementary", { name: "AI Assistant panel" }),
        ).not.toBeInTheDocument();
      });

      // Quick Add creates a ticket cleanly
      await user.click(screen.getByRole("button", { name: "+ Quick Add" }));
      const dialog = await screen.findByRole("dialog");
      await user.type(
        within(dialog).getByLabelText("Title"),
        "Wire saved views toolbar",
      );
      await user.click(
        within(dialog).getByRole("button", { name: "Create Ticket" }),
      );

      await waitFor(() => {
        expect(createTicket).toHaveBeenCalledWith(
          expect.objectContaining({
            title: "Wire saved views toolbar",
            project_id: "proj_core",
            goal_id: "goal_1",
          }),
        );
      });
    } finally {
      Object.defineProperty(window, "innerWidth", {
        writable: true,
        configurable: true,
        value: originalInnerWidth,
      });
    }
  });

  it("syncs Board URL filters cleanly, reconciles Stage vs Blocked-only, surfaces deleteView errors, and handles Detail Pane save/Escape/Done states", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();
    const { ApiError } = await import("./api/client");

    // Make deleteSavedView fail to verify error feedback
    vi.mocked(client.deleteSavedView).mockRejectedValueOnce(
      new ApiError(500, "internal_error", "Failed to delete view on server"),
    );

    const history = createMemoryHistory({
      initialEntries: ["/board?stage=in_progress&goalId=goal_1"],
    });

    const firstRender = render(<App apiClient={client} history={history} />);

    // Visible Stage filter reflects URL param
    const stageFilter = await screen.findByLabelText("Filter by stage");
    expect(stageFilter).toHaveValue("in_progress");

    // Toggling Blocked-only clears the conflicting stage filter
    await user.click(screen.getByRole("button", { name: "Blocked only" }));
    await waitFor(() => {
      expect(stageFilter).toHaveValue("");
    });

    // Clicking sidebar Board link resets all URL filters cleanly
    const nav = screen.getByRole("navigation", { name: "Primary navigation" });
    await user.click(within(nav).getByRole("link", { name: "Board" }));
    await waitFor(() => {
      expect(screen.getByLabelText("Filter by goal")).toHaveValue("");
      expect(
        screen.getByRole("button", { name: "Blocked only" }),
      ).toHaveAttribute("aria-pressed", "false");
    });

    // Deleting a saved view surfaces API error in an alert banner
    await user.click(
      await screen.findByRole("button", {
        name: "Delete saved view Blocked Triage",
      }),
    );
    expect(
      await screen.findByText("Failed to delete view on server"),
    ).toBeInTheDocument();

    // Open Ticket Detail pane, save changes, verify "Saved changes." survives refetch
    await user.click(
      await screen.findByRole("button", { name: "Build owner workspace API" }),
    );
    const detailPane = await screen.findByRole("complementary", {
      name: "Ticket detail pane",
    });
    const titleInput = within(detailPane).getByLabelText("Title");
    await user.clear(titleInput);
    await user.type(titleInput, "Build owner workspace API v2");
    await user.click(
      within(detailPane).getByRole("button", { name: "Save Changes" }),
    );
    expect(
      await within(detailPane).findByText("Saved changes."),
    ).toBeInTheDocument();

    // Escape closes StopTicketModal WITHOUT closing TicketDetailPane behind it
    await user.click(
      within(detailPane).getByRole("button", { name: "Stop Ticket" }),
    );
    expect(await screen.findByRole("dialog")).toBeInTheDocument();
    await user.keyboard("{Escape}");
    await waitFor(() => {
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
    });
    expect(
      screen.getByRole("complementary", { name: "Ticket detail pane" }),
    ).toBeInTheDocument();

    // Done tickets have #detail-stage-select disabled
    firstRender.unmount();
    const doneClient = createMockClient().client;
    const baseDetail = await doneClient.getTicketDetail("tkt_active_1");
    vi.mocked(doneClient.getTicketDetail).mockResolvedValue({
      ...baseDetail,
      ticket: { ...baseDetail.ticket, stage: "done" },
    });
    const doneHistory = createMemoryHistory({
      initialEntries: ["/board?ticket=tkt_active_1"],
    });
    render(<App apiClient={doneClient} history={doneHistory} />);
    const donePane = await screen.findByRole("complementary", {
      name: "Ticket detail pane",
    });
    await waitFor(() => {
      expect(within(donePane).getByLabelText("Stage")).toBeDisabled();
    });
  });

  it("prevents TicketDetailPane in-flight PATCH races, reconciles active saved views, and surfaces 4xx messages in Board and GlobalSearch", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();
    const { ApiError } = await import("./api/client");

    // Controlled deferred promises for PATCH race testing
    let resolveFirstSave!: (ticket: OwnerTicketSummary) => void;
    let rejectSecondSave!: (err: unknown) => void;
    let patchCount = 0;

    vi.mocked(client.updateTicket).mockImplementation(() => {
      patchCount += 1;
      if (patchCount === 1) {
        return new Promise<OwnerTicketSummary>((resolve) => {
          resolveFirstSave = resolve;
        });
      }
      return new Promise<OwnerTicketSummary>((_resolve, reject) => {
        rejectSecondSave = reject;
      });
    });

    const history = createMemoryHistory({
      initialEntries: ["/board?ticket=tkt_active_1"],
    });
    render(<App apiClient={client} history={history} />);

    // 1. Concurrent typing during an in-flight PATCH is preserved
    const detailPane = await screen.findByRole("complementary", {
      name: "Ticket detail pane",
    });
    const titleInput = await within(detailPane).findByLabelText("Title");
    await waitFor(() => {
      expect(titleInput).toHaveValue("Build owner workspace API");
    });

    await user.clear(titleInput);
    await user.type(titleInput, "Draft A1");
    await user.click(
      within(detailPane).getByRole("button", { name: "Save Changes" }),
    );
    await waitFor(() => {
      expect(client.updateTicket).toHaveBeenCalledTimes(1);
    });

    // Type additional edits while first PATCH is still pending
    await user.type(titleInput, " + more");
    const firstDetail = await client.getTicketDetail("tkt_active_1");
    resolveFirstSave({ ...firstDetail.ticket, title: "Draft A1" });

    expect(
      await within(detailPane).findByText(
        "Saved previous changes — unsaved edits remain.",
      ),
    ).toBeInTheDocument();
    expect(titleInput).toHaveValue("Draft A1 + more");

    // 2. Switching tickets while a PATCH is in flight does not leak error state onto the new ticket
    await user.click(
      within(detailPane).getByRole("button", { name: "Save Changes" }),
    );
    await waitFor(() => {
      expect(client.updateTicket).toHaveBeenCalledTimes(2);
    });

    // Close detail pane and open tkt_blocked_1 while tkt_active_1's PATCH is still pending
    await user.click(within(detailPane).getByRole("button", { name: "Close" }));
    await user.click(
      await screen.findByRole("button", { name: "Verify OIDC callback origins" }),
    );
    const secondPane = await screen.findByRole("complementary", {
      name: "Ticket detail pane",
    });
    const secondTitleInput = await within(secondPane).findByLabelText("Title");
    await waitFor(() => {
      expect(secondTitleInput).toHaveValue("Verify OIDC callback origins");
    });

    // Reject the in-flight PATCH for tkt_active_1; tkt_blocked_1 must NOT show the error
    rejectSecondSave(new ApiError(500, "internal_error", "Stale ticket save failed"));
    await waitFor(() => {
      expect(
        within(secondPane).queryByText("Stale ticket save failed"),
      ).not.toBeInTheDocument();
    });
    expect(
      within(secondPane).getByRole("button", { name: "Save Changes" }),
    ).toBeEnabled();

    await user.click(within(secondPane).getByRole("button", { name: "Close" }));

    // 3. Saved view highlight clears when external navigation resets filters
    const savedViewBtn = await screen.findByRole("button", {
      name: "Blocked Triage",
    });
    await user.click(savedViewBtn);
    await waitFor(() => {
      expect(savedViewBtn.closest(".saved-view-pill")).toHaveClass("active");
    });

    const nav = screen.getByRole("navigation", { name: "Primary navigation" });
    await user.click(within(nav).getByRole("link", { name: "Board" }));
    await waitFor(() => {
      expect(savedViewBtn.closest(".saved-view-pill")).not.toHaveClass("active");
    });

    // 4. GlobalSearch displays 4xx ApiError validation message instead of offline copy
    vi.mocked(client.searchWorkspace).mockRejectedValueOnce(
      new ApiError(
        400,
        "invalid_request",
        "search query must not exceed 256 bytes",
      ),
    );
    const globalSearchInput = screen.getByLabelText("Global search");
    expect(globalSearchInput).toHaveAttribute("maxlength", "256");
    await user.type(globalSearchInput, "test");
    expect(
      await screen.findByText("search query must not exceed 256 bytes"),
    ).toBeInTheDocument();

    // 5. BoardView displays 4xx ApiError validation message instead of unreachable copy
    vi.mocked(client.listTickets).mockRejectedValueOnce(
      new ApiError(400, "invalid_request", "invalid board filter query"),
    );
    const boardFilterInput = screen.getByLabelText("Filter board text");
    expect(boardFilterInput).toHaveAttribute("maxlength", "256");
    await user.type(boardFilterInput, "bad");
    expect(
      await screen.findByText("invalid board filter query"),
    ).toBeInTheDocument();
  });

  it("handles Round-3 safeguards: per-ticket save lock, optimistic detail cache update, non-blocking poll errors, and Board searchDraft preservation", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();

    // 1. Dashboard preserves loaded content and shows non-blocking banner on refresh failure
    const dashHistory = createMemoryHistory({ initialEntries: ["/dashboard"] });
    const dashRender = render(<App apiClient={client} history={dashHistory} />);
    expect(
      await screen.findByRole("region", { name: "Attention Required" }),
    ).toBeInTheDocument();

    vi.mocked(client.getDashboard).mockRejectedValueOnce(
      new Error("network blip"),
    );
    await user.click(screen.getByRole("button", { name: "Refresh" }));
    expect(
      await screen.findByText(
        "Background refresh failed — showing last loaded workspace metrics.",
      ),
    ).toBeInTheDocument();
    // Existing dashboard content stays mounted
    expect(
      screen.getByRole("region", { name: "Attention Required" }),
    ).toBeInTheDocument();
    dashRender.unmount();

    // 2. TicketDetailPane: per-ticket pending lock across ticket switches + setQueryData prevents snap-back when refetch fails
    let resolveTicketA!: (ticket: OwnerTicketSummary) => void;
    const baseDetailA = await client.getTicketDetail("tkt_active_1");
    const baseDetailB = await client.getTicketDetail("tkt_blocked_1");

    vi.mocked(client.updateTicket).mockImplementation((ticketId, body) => {
      if (ticketId === "tkt_active_1") {
        return new Promise<OwnerTicketSummary>((resolve) => {
          resolveTicketA = resolve;
        });
      }
      return Promise.resolve({
        ...baseDetailB.ticket,
        title: body.title ?? baseDetailB.ticket.title,
      });
    });

    const boardHistory = createMemoryHistory({
      initialEntries: ["/board?ticket=tkt_active_1"],
    });
    render(<App apiClient={client} history={boardHistory} />);

    const paneA = await screen.findByRole("complementary", {
      name: "Ticket detail pane",
    });
    const titleA = await within(paneA).findByLabelText("Title");
    await waitFor(() => {
      expect(titleA).toHaveValue("Build owner workspace API");
    });

    // Save ticket A (stays in flight)
    await user.clear(titleA);
    await user.type(titleA, "Build owner workspace API v3");
    await user.click(
      within(paneA).getByRole("button", { name: "Save Changes" }),
    );
    expect(
      within(paneA).getByRole("button", { name: "Saving..." }),
    ).toBeDisabled();

    // Switch to ticket B, save B (resolves immediately), then switch back to A while A is still pending
    await user.click(within(paneA).getByRole("button", { name: "Close" }));
    await user.click(
      await screen.findByRole("button", { name: "Verify OIDC callback origins" }),
    );
    const paneB = await screen.findByRole("complementary", {
      name: "Ticket detail pane",
    });
    const titleB = await within(paneB).findByLabelText("Title");
    await waitFor(() => {
      expect(titleB).toHaveValue("Verify OIDC callback origins");
    });
    await user.clear(titleB);
    await user.type(titleB, "Verify OIDC callback origins v2");

    // Make the post-save refetch for B fail to verify setQueryData prevents snap-back AND editor stays mounted
    vi.mocked(client.getTicketDetail).mockRejectedValueOnce(
      new Error("transient poll error"),
    );
    await user.click(
      within(paneB).getByRole("button", { name: "Save Changes" }),
    );
    expect(
      await within(paneB).findByText(
        "Background refresh failed — showing last loaded ticket details.",
      ),
    ).toBeInTheDocument();
    // Title stays updated via setQueryData and editor remains mounted!
    expect(within(paneB).getByLabelText("Title")).toHaveValue(
      "Verify OIDC callback origins v2",
    );

    // Switch back to ticket A while A's first save is STILL pending:
    // form hydrates the in-flight draft, Save button stays disabled, and resolving shows clean "Saved changes."
    await user.click(within(paneB).getByRole("button", { name: "Close" }));
    await user.click(
      await screen.findByRole("button", { name: "Build owner workspace API" }),
    );
    const paneAAgain = await screen.findByRole("complementary", {
      name: "Ticket detail pane",
    });
    expect(
      await within(paneAAgain).findByRole("button", { name: "Saving..." }),
    ).toBeDisabled();
    expect(within(paneAAgain).getByLabelText("Title")).toHaveValue(
      "Build owner workspace API v3",
    );

    // Finish A's save -> clean "Saved changes." (not misleading unsaved-edits banner)
    resolveTicketA({
      ...baseDetailA.ticket,
      title: "Build owner workspace API v3",
    });
    expect(
      await within(paneAAgain).findByText("Saved changes."),
    ).toBeInTheDocument();
    await waitFor(() => {
      expect(
        within(paneAAgain).getByRole("button", { name: "Save Changes" }),
      ).toBeEnabled();
    });
    await user.click(within(paneAAgain).getByRole("button", { name: "Close" }));

    // 3. BoardView preserves typed searchDraft when interacting with another filter within debounce window
    const filterInput = screen.getByLabelText("Filter board text");
    await user.type(filterInput, "OIDC");
    await user.selectOptions(
      screen.getByLabelText("Filter by ticket kind"),
      "code",
    );
    expect(filterInput).toHaveValue("OIDC");

    // Saving a view while searchDraft is present keeps the newly created saved view active
    await user.click(screen.getByRole("button", { name: "+ Save View" }));
    await user.type(screen.getByLabelText("Saved view name"), "OIDC Code");
    await user.click(screen.getByRole("button", { name: "Save" }));
    const createdPillBtn = await screen.findByRole("button", {
      name: "OIDC Code",
    });
    await waitFor(() => {
      expect(createdPillBtn.closest(".saved-view-pill")).toHaveClass("active");
    });

    // 4. External navigation (sidebar Board link) within debounce window cancels pending searchDraft
    await user.selectOptions(
      screen.getByLabelText("Filter by ticket kind"),
      "code",
    );
    await user.clear(filterInput);
    await user.type(filterInput, "ephemeral");
    expect(filterInput).toHaveValue("ephemeral");
    const nav = screen.getByRole("navigation", { name: "Primary navigation" });
    await user.click(within(nav).getByRole("link", { name: "Board" }));
    await waitFor(() => {
      expect(filterInput).toHaveValue("");
    });
    // Wait past the 180ms debounce window to ensure stale draft is never re-applied
    await new Promise((resolve) => setTimeout(resolve, 240));
    expect(filterInput).toHaveValue("");

    // 5. Offscreen PATCH failure preserves failed draft + error when reopening ticket
    let rejectOffscreenSave!: (err: unknown) => void;
    vi.mocked(client.updateTicket).mockImplementationOnce(
      () =>
        new Promise<OwnerTicketSummary>((_resolve, reject) => {
          rejectOffscreenSave = reject;
        }),
    );

    await user.click(
      await screen.findByRole("button", { name: "Verify OIDC callback origins" }),
    );
    const paneOffscreen = await screen.findByRole("complementary", {
      name: "Ticket detail pane",
    });
    const offscreenTitle = await within(paneOffscreen).findByLabelText("Title");
    await user.clear(offscreenTitle);
    await user.type(offscreenTitle, "Failed offscreen title draft");
    await user.click(
      within(paneOffscreen).getByRole("button", { name: "Save Changes" }),
    );

    // Close pane before the PATCH rejects
    await user.click(
      within(paneOffscreen).getByRole("button", { name: "Close" }),
    );
    const { ApiError } = await import("./api/client");
    rejectOffscreenSave(
      new ApiError(500, "internal_error", "Offscreen save failed"),
    );

    // Reopen ticket: error banner AND failed draft title are restored so user can retry
    await user.click(
      await screen.findByRole("button", { name: "Verify OIDC callback origins" }),
    );
    const reopenedPane = await screen.findByRole("complementary", {
      name: "Ticket detail pane",
    });
    expect(
      await within(reopenedPane).findByText("Offscreen save failed"),
    ).toBeInTheDocument();
    expect(within(reopenedPane).getByLabelText("Title")).toHaveValue(
      "Failed offscreen title draft",
    );
    await user.click(within(reopenedPane).getByRole("button", { name: "Close" }));

    // 6. Overlapping duplicate local navigations fired synchronously in the same tick
    // do not strand tokens or break subsequent external sidebar navigation reset
    const kindSelect = screen.getByLabelText("Filter by ticket kind");
    await user.selectOptions(kindSelect, "code");
    const allOrgBtn = screen.getByRole("button", { name: "All Org Tickets" });
    fireEvent.click(allOrgBtn);
    fireEvent.click(allOrgBtn);
    await waitFor(() => {
      expect(kindSelect).toHaveValue("");
    });
    await user.type(filterInput, "transient");
    expect(filterInput).toHaveValue("transient");
    await user.click(within(nav).getByRole("link", { name: "Board" }));
    await waitFor(() => {
      expect(filterInput).toHaveValue("");
    });
    await new Promise((resolve) => setTimeout(resolve, 240));
    expect(filterInput).toHaveValue("");
  }, 15_000);

  it("restores failed draft and error when an in-flight PATCH rejects after reopening a ticket before detail hydration completes", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();
    const { ApiError } = await import("./api/client");

    const baseDetailA = await client.getTicketDetail("tkt_active_1");
    let rejectSave!: (err: unknown) => void;
    vi.mocked(client.updateTicket).mockImplementationOnce(
      () =>
        new Promise<OwnerTicketSummary>((_resolve, reject) => {
          rejectSave = reject;
        }),
    );

    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    });
    const renderPane = (ticketId: string | null) => (
      <QueryClientProvider client={queryClient}>
        <WorkspaceApiProvider client={client}>
          <TicketDetailPane
            ticketId={ticketId}
            agents={[]}
            onClose={vi.fn()}
            onSelectTicket={vi.fn()}
            onRequestStageChange={vi.fn()}
            onRequestStop={vi.fn()}
          />
        </WorkspaceApiProvider>
      </QueryClientProvider>
    );

    const { rerender } = render(renderPane("tkt_active_1"));

    const pane = await screen.findByRole("complementary", {
      name: "Ticket detail pane",
    });
    const titleInput = await within(pane).findByLabelText("Title");
    await waitFor(() => {
      expect(titleInput).toHaveValue("Build owner workspace API");
    });

    // Submit PATCH (remains pending), close pane, and evict cached detail so reopen starts unhydrated
    await user.clear(titleInput);
    await user.type(titleInput, "Pre-hydration failed title");
    await user.click(
      within(pane).getByRole("button", { name: "Save Changes" }),
    );
    await waitFor(() => {
      expect(client.updateTicket).toHaveBeenCalledTimes(1);
    });

    rerender(renderPane(null));
    queryClient.removeQueries({ queryKey: ["ticket-detail", "tkt_active_1"] });

    let resolveDetail!: (detail: OwnerTicketDetailResponse) => void;
    vi.mocked(client.getTicketDetail).mockImplementationOnce(
      () =>
        new Promise<OwnerTicketDetailResponse>((resolve) => {
          resolveDetail = resolve;
        }),
    );

    // Reopen tkt_active_1: activeTicketIdRef === "tkt_active_1" while loadedTicketIdRef === null
    rerender(renderPane("tkt_active_1"));
    const reopened = await screen.findByRole("complementary", {
      name: "Ticket detail pane",
    });
    expect(
      within(reopened).getByText("Loading ticket details..."),
    ).toBeInTheDocument();

    // Reject PATCH while still unhydrated, then resolve detail query with pre-save server ticket
    rejectSave(
      new ApiError(500, "internal_error", "Failed during pre-hydration reopen"),
    );
    await new Promise((resolve) => setTimeout(resolve, 0));
    resolveDetail(baseDetailA);

    expect(
      await within(reopened).findByText("Failed during pre-hydration reopen"),
    ).toBeInTheDocument();
    expect(await within(reopened).findByLabelText("Title")).toHaveValue(
      "Pre-hydration failed title",
    );
  });

  it("coordinates multi-overlay Escape and ignores Cmd/Ctrl+K while QuickAddModal is open over TicketDetailPane", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();
    const history = createMemoryHistory({
      initialEntries: ["/board?ticket=tkt_active_1"],
    });

    render(<App apiClient={client} history={history} />);

    // TicketDetailPane is open
    const detailPane = await screen.findByRole("complementary", {
      name: "Ticket detail pane",
    });
    expect(
      await within(detailPane).findByLabelText("Title"),
    ).toBeInTheDocument();

    // Open QuickAddModal on top of TicketDetailPane
    await user.click(screen.getByRole("button", { name: "+ Quick Add" }));
    const quickAddDialog = await screen.findByRole("dialog");
    expect(quickAddDialog).toBeInTheDocument();

    // Cmd/Ctrl+K must NOT focus Global Search while a modal dialog is open
    const globalSearchInput = screen.getByLabelText("Global search");
    await user.keyboard("{Control>}k{/Control}");
    expect(document.activeElement).not.toBe(globalSearchInput);

    // Pressing Escape closes QuickAddModal while leaving TicketDetailPane open
    await user.keyboard("{Escape}");
    await waitFor(() => {
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
    });
    expect(
      screen.getByRole("complementary", { name: "Ticket detail pane" }),
    ).toBeInTheDocument();

    // Next Escape closes TicketDetailPane
    await user.keyboard("{Escape}");
    await waitFor(() => {
      expect(
        screen.queryByRole("complementary", { name: "Ticket detail pane" }),
      ).not.toBeInTheDocument();
    });
  });
});
