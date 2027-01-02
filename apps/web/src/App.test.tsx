import { StrictMode } from "react";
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
import { ApiError, type DispatchApiClient } from "./api/client";
import { WorkspaceApiProvider } from "./api/workspace";
import { App } from "./App";
import { AgentChatPanel } from "./components/AgentChatPanel";
import { TicketDetailPane } from "./components/TicketDetailPane";
import type {
  AgentChatMessageItem,
  AgentChatSessionSummary,
  AgentHarnessAuthItem,
  AgentsTeamsResponse,
  DashboardResponse,
  HostItem,
  InboxCardItem,
  OwnerProjectDetail,
  OwnerProductDetail,
  OwnerRoutineItem,
  OwnerSettingsResponse,
  OwnerTicketDetailResponse,
  OwnerTicketSummary,
  ProviderAuthSessionSnapshot,
  RuntimeKind,
  RuntimeProviderItem,
  SavedViewItem,
  WorkspaceAiChatResponse,
} from "./types";

function agentSettings() {
  return within(screen.getByRole("dialog", { name: /^Agent Settings —/ }));
}

function createMockClient() {
  const now = "2026-12-13T18:00:00Z";

  let providersState: RuntimeProviderItem[] = [
    {
      runtime_kind: "codex",
      display_name: "Codex",
      status: "connected",
      mode: "managed_local",
      available_modes: ["managed_local", "external_ws"],
      enabled: true,
      binary_found: true,
      has_saved_secret: false,
      supports_browser_auth: true,
      capabilities: {
        supports_streaming: true,
        supports_session_resume: true,
        supports_mcp: true,
        supports_steer: true,
        supports_interrupt: true,
        supports_worktree_edits: true,
        supports_live_approvals: true,
      },
      binary_path: "codex",
      args: ["app-server"],
      inherit_user_home: true,
      account_hint: "Logged in using ChatGPT",
      last_verified_at: now,
    },
    {
      runtime_kind: "antigravity",
      display_name: "Antigravity",
      status: "auth_required",
      mode: "local_acp",
      available_modes: ["local_acp"],
      enabled: true,
      binary_found: true,
      has_saved_secret: false,
      supports_browser_auth: true,
      capabilities: {
        supports_streaming: true,
        supports_session_resume: true,
        supports_mcp: true,
        supports_steer: false,
        supports_interrupt: true,
        supports_worktree_edits: true,
        supports_live_approvals: true,
      },
      binary_path: "agy",
      args: ["acp", "--stdio"],
      app_data_dir: "./.data/providers/antigravity",
      inherit_user_home: false,
    },
    {
      runtime_kind: "cursor_cloud",
      display_name: "Cursor",
      status: "auth_required",
      mode: "local_acp",
      available_modes: ["local_acp", "cloud_api"],
      enabled: true,
      binary_found: true,
      has_saved_secret: false,
      supports_browser_auth: true,
      capabilities: {
        supports_streaming: true,
        supports_session_resume: true,
        supports_mcp: true,
        supports_steer: false,
        supports_interrupt: true,
        supports_worktree_edits: true,
        supports_live_approvals: true,
      },
      binary_path: "cursor-agent",
      args: ["acp"],
      inherit_user_home: true,
    },
  ];
  const authSessionsState = new Map<RuntimeKind, ProviderAuthSessionSnapshot>();

  let hostsState: HostItem[] = [
    {
      id: "host_local",
      org_id: "org_demo",
      name: "Local Host",
      kind: "local",
      connection_status: "online",
      hostname: "control-plane-01",
      os: "linux",
      arch: "x86_64",
      daemon_version: "0.1.0",
      installed_runtimes: {
        codex: true,
        antigravity: true,
        cursor_cloud: true,
      },
      assigned_agent_count: 2,
      active_runs: 0,
      queued_runs: 0,
      last_seen_at: now,
    },
    {
      id: "host_remote_1",
      org_id: "org_demo",
      name: "Worker Node A",
      kind: "remote",
      connection_status: "online",
      hostname: "worker-a.local",
      os: "linux",
      arch: "aarch64",
      daemon_version: "0.1.0",
      installed_runtimes: {
        codex: true,
        antigravity: true,
        cursor_cloud: false,
      },
      assigned_agent_count: 1,
      max_concurrent_runs: 2,
      active_runs: 1,
      queued_runs: 1,
      last_seen_at: now,
      created_at: now,
    },
  ];
  const agentAuthState = new Map<string, AgentHarnessAuthItem>();
  const agentAuthSessions = new Map<string, ProviderAuthSessionSnapshot>();

  function getOrBuildAgentAuth(agentId: string): AgentHarnessAuthItem {
    const cached = agentAuthState.get(agentId);
    if (cached) return { ...cached };
    const agent = agentsState.agents.find((a) => a.id === agentId);
    const runtime = agent?.runtime ?? "codex";
    const hostId = agent?.host_id ?? "host_local";
    const host = hostsState.find((h) => h.id === hostId) ?? hostsState[0]!;
    const displayName =
      runtime === "codex"
        ? "Codex"
        : runtime === "antigravity"
          ? "Antigravity"
          : "Cursor";
    const mode = runtime === "codex" ? "managed_local" : "local_acp";
    const initial: AgentHarnessAuthItem = {
      agent_id: agentId,
      org_id: "org_demo",
      host_id: host.id,
      host_name: host.name,
      host_kind: host.kind,
      host_status: host.connection_status,
      runtime_kind: runtime,
      display_name: displayName,
      status:
        host.connection_status === "offline"
          ? "host_offline"
          : (agent?.harness_auth_status ?? "auth_required"),
      mode,
      available_modes:
        runtime === "codex"
          ? ["managed_local", "external_ws"]
          : runtime === "cursor_cloud"
            ? ["local_acp", "cloud_api"]
            : ["local_acp"],
      binary_found:
        runtime === "codex"
          ? Boolean(host.installed_runtimes.codex)
          : runtime === "antigravity"
            ? Boolean(host.installed_runtimes.antigravity)
            : Boolean(host.installed_runtimes.cursor_cloud),
      has_saved_secret: false,
      supports_browser_auth: true,
      capabilities: {
        supports_streaming: true,
        supports_session_resume: true,
        supports_mcp: true,
        supports_steer: runtime === "codex",
        supports_interrupt: true,
        supports_worktree_edits: true,
        supports_live_approvals: true,
      },
      binary_path:
        runtime === "codex"
          ? "codex"
          : runtime === "antigravity"
            ? "agy"
            : "cursor-agent",
      account_hint: agent?.harness_account_hint,
      last_verified_at:
        agent?.harness_auth_status === "connected" ? now : undefined,
    };
    agentAuthState.set(agentId, initial);
    return { ...initial };
  }

  let tickets: OwnerTicketSummary[] = [
    {
      id: "tkt_active_1",
      org_id: "org_demo",
      product_id: "prod_core",
      product_name: "Dispatch Core",
      project_id: "proj_1",
      project_title: "Ship Kanban Workspace",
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
      product_id: "prod_core",
      product_name: "Dispatch Core",
      project_id: "proj_1",
      project_title: "Ship Kanban Workspace",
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

  let inboxCards: InboxCardItem[] = [
    {
      id: "card_inbox_1",
      org_id: "org_demo",
      product_id: "prod_core",
      product_name: "Dispatch Core",
      project_id: "proj_1",
      project_title: "Ship Kanban Workspace",
      ticket_id: "tkt_blocked_1",
      ticket_title: "Verify OIDC callback origins",
      ticket_stage: "blocked",
      requested_by: "agent_cursor",
      requested_by_name: "CursorCloud Reviewer",
      title: "Approve OIDC callback origin list",
      kind: "clarification_question",
      status: "pending",
      why_you: "Owner approval required to add a new callback origin.",
      recommendation: "Approve https://app.example.com first.",
      evidence: [
        {
          label: "Clarification Question",
          kind: "question",
          reference: "Which callback origin should be added first?",
        },
        {
          label: "Callback audit",
          kind: "log",
          reference: "oidc-callback-audit.log",
        },
      ],
      impact: "Unblocks OIDC callback verification ticket.",
      after_your_answer: "Restores blocked ticket to Ready.",
      options: ["https://app.example.com", "https://staging.example.com"],
      is_unknown_outcome_hold: false,
      created_at: now,
    },
  ];

  let agentsState: AgentsTeamsResponse = {
    org_id: "org_demo",
    teams: [
      {
        id: "team_core",
        org_id: "org_demo",
        name: "Core Platform",
        key: "CORE",
        agent_count: 3,
      },
    ],
    agents: [
      {
        id: "agent_codex",
        org_id: "org_demo",
        team_id: "team_core",
        team_name: "Core Platform",
        name: "Codex Builder",
        role: "engineer",
        runtime: "codex",
        direct_report_ids: ["agent_cursor"],
        status: "active",
        presence: "busy",
        model: "codex-default",
        profile: "builder",
        active_execution: {
          execution_id: "exec_1",
          ticket_id: "tkt_active_1",
          ticket_title: "Build owner workspace API",
          project_id: "proj_1",
          agent_id: "agent_codex",
          agent_name: "Codex Builder",
          runtime: "codex",
          outcome: "running",
          started_at: now,
        },
        last_heartbeat_at: now,
        credential_grants: [],
        execution_permissions: ["read_repo", "open_pull_request"],
        tokens: [],
      },
      {
        id: "agent_cursor",
        org_id: "org_demo",
        team_id: "team_core",
        team_name: "Core Platform",
        name: "CursorCloud Reviewer",
        role: "reviewer",
        runtime: "cursor_cloud",
        host_id: "host_local",
        host_name: "Local Host",
        host_kind: "local",
        host_status: "online",
        harness_auth_status: "auth_required",
        reports_to: "agent_codex",
        direct_report_ids: [],
        status: "active",
        presence: "idle",
        credential_grants: [],
        execution_permissions: ["read_repo"],
        tokens: [],
      },
      {
        id: "agent_antigravity",
        org_id: "org_demo",
        team_id: "team_core",
        team_name: "Core Platform",
        name: "Antigravity Planner",
        role: "architect",
        runtime: "antigravity",
        host_id: "host_remote_1",
        host_name: "Worker Node A",
        host_kind: "remote",
        host_status: "online",
        harness_auth_status: "auth_required",
        direct_report_ids: [],
        status: "paused",
        presence: "offline",
        credential_grants: [],
        execution_permissions: ["read_repo"],
        tokens: [],
      },
    ],
  };

  let projectsState: OwnerProjectDetail[] = [
    {
      id: "proj_1",
      org_id: "org_demo",
      product_id: "prod_core",
      product_name: "Dispatch Core",
      title: "Ship Kanban Workspace",
      description: "End-to-end Atlas workspace",
      status: "active",
      scope: {
        allowed_repositories: ["acme/dispatch"],
        allowed_environments: [{ name: "staging", tier: "staging" }],
        allowed_actions: ["read_repo", "open_pull_request"],
        inherited_from_product: true,
      },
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
      created_at: now,
      updated_at: now,
    },
  ];

  let routinesState: OwnerRoutineItem[] = [
    {
      id: "rtn_1",
      org_id: "org_demo",
      product_id: "prod_core",
      product_name: "Dispatch Core",
      project_id: "proj_1",
      assigned_agent_id: "agent_codex",
      assigned_agent_name: "Codex Builder",
      name: "Weekday PR Audit",
      schedule_cron: "0 9 * * 1-5",
      prompt_template: "Check open pull requests for stale approvals.",
      enabled: true,
      created_at: now,
      updated_at: now,
    },
  ];

  let chatSessionsState: AgentChatSessionSummary[] = [
    {
      id: "chat_prod_core_1",
      org_id: "org_demo",
      agent_id: "agent_codex",
      agent_name: "Codex Builder",
      agent_role: "engineer",
      agent_runtime_kind: "codex",
      agent_status: "active",
      agent_model: "codex-default",
      scope_kind: "product",
      product_id: "prod_core",
      product_name: "Dispatch Core",
      title: "Dispatch Core · Codex Builder",
      pinned: true,
      status: "active",
      message_count: 2,
      last_message_preview: "All core checks are green.",
      created_at: now,
      updated_at: now,
      last_message_at: now,
    },
  ];

  const chatMessagesBySession: Record<string, AgentChatMessageItem[]> = {
    chat_prod_core_1: [
      {
        id: "cmsg_seed_1",
        session_id: "chat_prod_core_1",
        seq: 1,
        role: "owner",
        content: "How is Dispatch Core looking?",
        status: "completed",
        created_at: now,
      },
      {
        id: "cmsg_seed_2",
        session_id: "chat_prod_core_1",
        seq: 2,
        role: "agent",
        content: "All core checks are green.",
        model: "codex-default",
        status: "completed",
        created_at: now,
      },
    ],
  };

  let productsState: OwnerProductDetail[] = [
    {
      product_id: "prod_core",
      org_id: "org_demo",
      name: "Dispatch Core",
      slug: "dispatch-core",
      description: "Multi-agent orchestration control plane",
      status: "active",
      created_at: now,
      updated_at: now,
      allowed_repositories: ["acme/dispatch"],
      auto_merge_repositories: [],
      allowed_environments: [{ name: "staging", tier: "staging" }],
      allowed_actions: ["read_repo", "open_pull_request"],
      execution_guardrails: {
        stall_timeout_secs: 600,
        soft_checkpoint_secs: 2700,
        hard_ceiling_secs: 5400,
      },
      project_guardrails: {
        max_active_secs: 14400,
        max_attempts: 15,
        max_review_rounds: 3,
      },
      project_count: 1,
      active_project_count: 1,
      ticket_count: 2,
      in_progress_tickets: 1,
      blocked_tickets: 1,
      done_tickets: 0,
      routine_count: 1,
    },
  ];

  let settingsState: OwnerSettingsResponse = {
    org_id: "org_demo",
    org_name: "Demo Org",
    oidc: {
      configured: true,
      issuer_configured: true,
      desktop_redirect_configured: true,
      allowed_web_origins: ["http://localhost:5173"],
    },
    guardrail_defaults: {
      execution_guardrails: {
        stall_timeout_secs: 600,
        soft_checkpoint_secs: 2700,
        hard_ceiling_secs: 5400,
      },
      project_guardrails: {
        max_active_secs: 14400,
        max_attempts: 15,
        max_review_rounds: 3,
      },
      object_store_backend: "s3",
      log_retention_days: 30,
    },
    writing_pipeline: {
      enabled: true,
      configured: true,
      stages: ["clarity", "tone"],
      fallback_tag: "[unrefined]",
    },
    linear_team_mappings: [
      {
        team_id: "team_core",
        team_name: "Core Platform",
        team_key: "CORE",
        mappings: [
          {
            stage: "backlog",
            linear_state_id: "st_1",
            linear_state_name: "Backlog",
            linear_state_type: "backlog",
          },
          {
            stage: "done",
            linear_state_id: "st_6",
            linear_state_name: "Done",
            linear_state_type: "completed",
          },
        ],
      },
    ],
  };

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
      stopped_projects: 0,
      items: [
        {
          id: "blocked:tkt_blocked_1",
          kind: "blocked_ticket",
          severity: "high",
          title: "Verify OIDC callback origins",
          summary:
            "Awaiting OIDC redirect approval — Owner: owner · Next: Approve callback URI in Inbox",
          product_id: "prod_core",
          product_name: "Dispatch Core",
          project_id: "proj_1",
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
          project_id: "proj_1",
          agent_id: "agent_codex",
          agent_name: "Codex Builder",
          runtime: "codex",
          outcome: "running",
          started_at: now,
        },
      ],
    },
    active_projects: [
      {
        id: "proj_1",
        product_id: "prod_core",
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
    products: [
      {
        product_id: "prod_core",
        name: "Dispatch Core",
        slug: "dispatch-core",
        description: "Multi-agent orchestration control plane",
        status: "active",
        allowed_repositories: ["acme/dispatch"],
        execution_guardrails: {
          stall_timeout_secs: 900,
          soft_checkpoint_secs: 2700,
          hard_ceiling_secs: 3600,
        },
        project_guardrails: {
          max_active_secs: 14400,
          max_attempts: 15,
          max_review_rounds: 3,
        },
        project_count: 1,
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
        product_id: body.product_id,
        project_id: body.project_id,
        project_title: "Ship Kanban Workspace",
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
      project_guardrails: {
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
        if (params?.product_id && t.product_id !== params.product_id) return false;
        if (params?.project_id && t.project_id !== params.project_id) return false;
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
    resumeTicket: vi.fn<DispatchApiClient["resumeTicket"]>(async (ticketId) => {
      tickets = tickets.map((t) =>
        t.id === ticketId ? { ...t, stopped: false } : t,
      );
      return {
        ticket_id: ticketId,
        resumed: true,
        resumed_at: now,
      };
    }),
    searchWorkspace: vi.fn(async (params) => ({
      org_id: "org_demo",
      query: params.q,
      tickets: tickets
        .filter((t) => t.title.toLowerCase().includes(params.q.toLowerCase()))
        .map((t) => ({
          id: t.id,
          product_id: t.product_id,
          project_id: t.project_id,
          title: t.title,
          stage: t.stage,
          kind: t.kind,
        })),
      projects: projectsState
        .filter((p) => p.title.toLowerCase().includes(params.q.toLowerCase()))
        .map((p) => ({
          id: p.id,
          product_id: p.product_id,
          product_name: p.product_name,
          title: p.title,
          status: p.status,
        })),
      products: productsState
        .filter(
          (p) =>
            p.name.toLowerCase().includes(params.q.toLowerCase()) ||
            p.slug.toLowerCase().includes(params.q.toLowerCase()),
        )
        .map((p) => ({
          product_id: p.product_id,
          name: p.name,
          slug: p.slug,
          status: p.status,
          allowed_repositories: p.allowed_repositories,
        })),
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
    listInbox: vi.fn<DispatchApiClient["listInbox"]>(async (params) => {
      const status = params?.status ?? "pending";
      const filtered = inboxCards.filter((c) => {
        if (status !== "all" && c.status !== status) return false;
        if (params?.kind && c.kind !== params.kind) return false;
        return true;
      });
      return {
        org_id: "org_demo",
        cards: filtered,
        pending_count: inboxCards.filter((c) => c.status === "pending").length,
        resolved_count: inboxCards.filter((c) => c.status === "resolved")
          .length,
        total: filtered.length,
      };
    }),
    answerQuestion: vi.fn(async () => {
      throw new ApiError(404, "not_found", "question not found");
    }),
    dismissQuestion: vi.fn(async () => {
      throw new ApiError(404, "not_found", "question not found");
    }),
    resolveInboxCard: vi.fn<DispatchApiClient["resolveInboxCard"]>(
      async (cardId, body) => {
        const card = inboxCards.find((c) => c.id === cardId)!;
        const resolved: InboxCardItem = {
          ...card,
          status: "resolved",
          resolved_at: now,
          resolution: {
            action: body.action,
            summary:
              body.selected_option ?? body.note ?? "Approved by owner",
            selected_option: body.selected_option ?? undefined,
            note: body.note ?? undefined,
            resolved_by: "owner-1",
            resolved_at: now,
          },
        };
        inboxCards = inboxCards.map((c) => (c.id === cardId ? resolved : c));
        return {
          card: resolved,
          answered_questions: 1,
          ticket_unblocked:
            body.action === "accept" || body.action === "choose_alternative",
        };
      },
    ),
    listAgentsAndTeams: vi.fn<DispatchApiClient["listAgentsAndTeams"]>(
      async () => agentsState,
    ),
    updateAgentConfig: vi.fn<DispatchApiClient["updateAgentConfig"]>(
      async (agentId, body) => {
        const existing = agentsState.agents.find((a) => a.id === agentId)!;
        const nextTeamId = body.team_id ?? existing.team_id;
        const nextTeamName =
          agentsState.teams.find((t) => t.id === nextTeamId)?.name ??
          existing.team_name;
        const updated = {
          ...existing,
          name: body.name ?? existing.name,
          role: body.role ?? existing.role,
          team_id: nextTeamId,
          team_name: nextTeamName,
          runtime: body.runtime_kind ?? existing.runtime,
          status: body.availability ?? existing.status,
          host_id: body.clear_host_id
            ? undefined
            : (body.host_id ?? existing.host_id),
          // A new harness cannot run the old one's model, so the server drops it.
          model:
            body.clear_model ||
            (body.runtime_kind && body.runtime_kind !== existing.runtime)
              ? undefined
              : (body.model ?? existing.model),
          profile: body.clear_profile
            ? undefined
            : (body.profile ?? existing.profile),
          reports_to: body.clear_reports_to
            ? undefined
            : (body.reports_to ?? existing.reports_to),
        };
        agentsState = {
          ...agentsState,
          agents: agentsState.agents.map((a) =>
            a.id === agentId ? updated : a,
          ),
        };
        return updated;
      },
    ),
    updateTeam: vi.fn<DispatchApiClient["updateTeam"]>(
      async (teamId, body) => {
        const existing = agentsState.teams.find((t) => t.id === teamId)!;
        const updated = {
          ...existing,
          name: body.name ?? existing.name,
          lead_agent_id: body.clear_lead_agent_id
            ? undefined
            : (body.lead_agent_id ?? existing.lead_agent_id),
        };
        agentsState = {
          ...agentsState,
          teams: agentsState.teams.map((t) => (t.id === teamId ? updated : t)),
        };
        return updated;
      },
    ),
    rotateAgentToken: vi.fn<DispatchApiClient["rotateAgentToken"]>(
      async (agentId, body) => ({
        org_id: "org_demo",
        agent_id: agentId,
        revoked_count: 1,
        token_id: "wtok_rotated_1",
        label: body?.label ?? undefined,
        bearer_token: "dsp_wrk_onetime_secret_token_xyz",
        token_type: "Bearer",
        created_at: now,
        expires_at: "2026-12-14T18:00:00Z",
      }),
    ),
    createRosterRequest: vi.fn<DispatchApiClient["createRosterRequest"]>(
      async (body) => {
        const newCard: InboxCardItem = {
          id: "card_roster_1",
          org_id: "org_demo",
          product_id: "prod_core",
          title: `Roster Request: ${body.action} ${body.proposed_name ?? body.target_agent_id ?? "agent"}`,
          kind: "plan_action_approval",
          status: "pending",
          why_you: "Roster changes require owner approval.",
          recommendation: "Approve onboarding request.",
          evidence: [],
          impact: "Updates persistent agent roster.",
          after_your_answer: "Authorizes provisioning.",
          options: ["Approve roster change", "Reject request"],
          is_unknown_outcome_hold: false,
          created_at: now,
        };
        inboxCards = [...inboxCards, newCard];
        return { decision_card: newCard };
      },
    ),
    listProjects: vi.fn<DispatchApiClient["listProjects"]>(async () => ({
      org_id: "org_demo",
      projects: projectsState,
    })),
    createProject: vi.fn<DispatchApiClient["createProject"]>(async (body) => {
      const created: OwnerProjectDetail = {
        id: "proj_created_1",
        org_id: "org_demo",
        product_id: body.product_id,
        title: body.title,
        description: body.description ?? "",
        status: "active",
        scope: {
          allowed_repositories: body.allowed_repositories ?? ["acme/dispatch"],
          allowed_environments: [{ name: "staging", tier: "staging" }],
          allowed_actions: body.allowed_actions ?? ["read_repo"],
          inherited_from_product: !body.allowed_repositories,
        },
        usage: { active_secs: 0, attempts: 0, review_rounds: 0 },
        guardrails: {
          max_active_secs: 14400,
          max_attempts: 15,
          max_review_rounds: 3,
        },
        guardrail_status: { status: "within_allowance" },
        total_tickets: 0,
        done_tickets: 0,
        blocked_tickets: 0,
        in_progress_tickets: 0,
        stopped: false,
        created_at: now,
        updated_at: now,
      };
      projectsState = [...projectsState, created];
      return created;
    }),
    stopProject: vi.fn<DispatchApiClient["stopProject"]>(async (projectId, body) => {
      projectsState = projectsState.map((g) =>
        g.id === projectId
          ? {
              ...g,
              stopped: true,
              stop_reason: body?.reason ?? "Stopped by owner",
            }
          : g,
      );
      return {
        project_id: projectId,
        scope: "project",
        reason: body?.reason ?? "Stopped by owner",
        affected_executions: 1,
        stopped_at: now,
      };
    }),
    resumeProject: vi.fn<DispatchApiClient["resumeProject"]>(async (projectId) => {
      projectsState = projectsState.map((g) =>
        g.id === projectId
          ? {
              ...g,
              stopped: false,
              stop_reason: undefined,
            }
          : g,
      );
      return {
        project_id: projectId,
        resumed: true,
        resumed_at: now,
      };
    }),
    listRoutines: vi.fn<DispatchApiClient["listRoutines"]>(async () => ({
      org_id: "org_demo",
      routines: routinesState,
    })),
    createRoutine: vi.fn<DispatchApiClient["createRoutine"]>(async (body) => {
      const created: OwnerRoutineItem = {
        id: "rtn_created_1",
        org_id: "org_demo",
        product_id: body.product_id,
        project_id: body.project_id ?? undefined,
        assigned_agent_id: body.assigned_agent_id ?? undefined,
        name: body.name,
        schedule_cron: body.schedule_cron,
        prompt_template: body.prompt_template,
        enabled: body.enabled ?? true,
        created_at: now,
        updated_at: now,
      };
      routinesState = [...routinesState, created];
      return created;
    }),
    updateRoutine: vi.fn<DispatchApiClient["updateRoutine"]>(
      async (routineId, body) => {
        const existing = routinesState.find((r) => r.id === routineId)!;
        const updated = {
          ...existing,
          enabled: body.enabled ?? existing.enabled,
          name: body.name ?? existing.name,
          schedule_cron: body.schedule_cron ?? existing.schedule_cron,
          prompt_template: body.prompt_template ?? existing.prompt_template,
        };
        routinesState = routinesState.map((r) =>
          r.id === routineId ? updated : r,
        );
        return updated;
      },
    ),
    listProducts: vi.fn<DispatchApiClient["listProducts"]>(async () => ({
      org_id: "org_demo",
      products: productsState,
    })),
    createProduct: vi.fn<DispatchApiClient["createProduct"]>(async (body) => {
      const created: OwnerProductDetail = {
        product_id: `prod_${productsState.length + 1}`,
        org_id: body.org_id ?? "org_demo",
        name: body.name,
        slug:
          body.slug ??
          body.name
            .toLowerCase()
            .replace(/[^a-z0-9]+/g, "-")
            .replace(/^-+|-+$/g, ""),
        description: body.description ?? "",
        status: body.status ?? "active",
        created_at: now,
        updated_at: now,
        allowed_repositories: body.allowed_repositories ?? [],
        auto_merge_repositories: body.auto_merge_repositories ?? [],
        allowed_environments: body.allowed_environments ?? [],
        allowed_actions: body.allowed_actions ?? [],
        execution_guardrails: body.execution_guardrails ?? {
          stall_timeout_secs: 600,
          soft_checkpoint_secs: 2700,
          hard_ceiling_secs: 5400,
        },
        project_guardrails: body.project_guardrails ?? {
          max_active_secs: 14400,
          max_attempts: 15,
          max_review_rounds: 3,
        },
        project_count: 0,
        active_project_count: 0,
        ticket_count: 0,
        in_progress_tickets: 0,
        blocked_tickets: 0,
        done_tickets: 0,
        routine_count: 0,
      };
      productsState = [...productsState, created];
      return created;
    }),
    updateProduct: vi.fn<DispatchApiClient["updateProduct"]>(
      async (productId, body) => {
        const existing = productsState.find((p) => p.product_id === productId)!;
        const updated: OwnerProductDetail = {
          ...existing,
          name: body.name ?? existing.name,
          description: body.description ?? existing.description,
          status: body.status ?? existing.status,
          updated_at: now,
        };
        productsState = productsState.map((p) =>
          p.product_id === productId ? updated : p,
        );
        return updated;
      },
    ),
    updateProductPolicy: vi.fn<DispatchApiClient["updateProductPolicy"]>(
      async (productId, body) => {
        const existing = productsState.find((p) => p.product_id === productId)!;
        const updated = {
          ...existing,
          allowed_repositories:
            body.allowed_repositories ?? existing.allowed_repositories,
          auto_merge_repositories:
            body.auto_merge_repositories ?? existing.auto_merge_repositories,
          allowed_environments:
            body.allowed_environments ?? existing.allowed_environments,
          allowed_actions: body.allowed_actions ?? existing.allowed_actions,
        };
        productsState = productsState.map((p) =>
          p.product_id === productId ? updated : p,
        );
        return updated;
      },
    ),
    getSettings: vi.fn<DispatchApiClient["getSettings"]>(
      async () => settingsState,
    ),
    updateLinearMappings: vi.fn<DispatchApiClient["updateLinearMappings"]>(
      async (teamId, body) => {
        const team = settingsState.linear_team_mappings.find(
          (t) => t.team_id === teamId,
        )!;
        const updated = { ...team, mappings: body.mappings };
        settingsState = {
          ...settingsState,
          linear_team_mappings: settingsState.linear_team_mappings.map((t) =>
            t.team_id === teamId ? updated : t,
          ),
        };
        return updated;
      },
    ),
    sendAiChat: vi.fn<DispatchApiClient["sendAiChat"]>(async (body) => ({
      status: "answered",
      reply: `Grounded answer for "${body.message}" on ${body.context?.route ?? "/board"}`,
      model: "mock-ai",
      grounded_entities: body.context?.ticket_id
        ? [`ticket:${body.context.ticket_id}`]
        : [],
      redaction_applied: false,
    })),
    listChatSessions: vi.fn<DispatchApiClient["listChatSessions"]>(
      async (params) => {
        const filtered = chatSessionsState
          .filter((s) => {
            if (!params?.include_archived && s.status === "archived") {
              return false;
            }
            if (params?.agent_id && s.agent_id !== params.agent_id) {
              return false;
            }
            if (params?.scope_kind && s.scope_kind !== params.scope_kind) {
              return false;
            }
            if (params?.product_id && s.product_id !== params.product_id) {
              return false;
            }
            if (params?.project_id && s.project_id !== params.project_id) {
              return false;
            }
            if (params?.ticket_id && s.ticket_id !== params.ticket_id) {
              return false;
            }
            return true;
          })
          .sort((a, b) => {
            if (a.pinned !== b.pinned) return a.pinned ? -1 : 1;
            const tDiff = b.last_message_at.localeCompare(a.last_message_at);
            return tDiff !== 0 ? tDiff : b.id.localeCompare(a.id);
          });
        return {
          org_id: "org_demo",
          sessions: filtered,
        };
      },
    ),
    createChatSession: vi.fn<DispatchApiClient["createChatSession"]>(
      async (body) => {
        const agent = agentsState.agents.find((a) => a.id === body.agent_id)!;
        const product = body.product_id
          ? productsState.find((p) => p.product_id === body.product_id)
          : undefined;
        const scopeKind = body.scope_kind ?? "workspace";
        const id = `chat_created_${chatSessionsState.length + 1}`;
        const title =
          body.title?.trim() ||
          (product ? `${product.name} · ${agent.name}` : `Chat with ${agent.name}`);
        const created: AgentChatSessionSummary = {
          id,
          org_id: body.org_id ?? "org_demo",
          agent_id: agent.id,
          agent_name: agent.name,
          agent_role: agent.role,
          agent_runtime_kind: agent.runtime,
          agent_status: agent.status,
          agent_model: agent.model,
          scope_kind: scopeKind,
          product_id: body.product_id ?? undefined,
          product_name: product?.name,
          project_id: body.project_id ?? undefined,
          ticket_id: body.ticket_id ?? undefined,
          title,
          pinned: body.pinned ?? false,
          status: "active",
          message_count: 0,
          created_at: now,
          updated_at: now,
          last_message_at: now,
        };
        chatSessionsState = [created, ...chatSessionsState];
        chatMessagesBySession[id] = [];
        return { session: created, messages: [] };
      },
    ),
    getChatSession: vi.fn<DispatchApiClient["getChatSession"]>(
      async (sessionId) => {
        const session = chatSessionsState.find((s) => s.id === sessionId);
        if (!session) {
          throw new ApiError(404, "not_found", "chat session not found");
        }
        return {
          session,
          messages: chatMessagesBySession[sessionId] ?? [],
        };
      },
    ),
    updateChatSession: vi.fn<DispatchApiClient["updateChatSession"]>(
      async (sessionId, body) => {
        const existing = chatSessionsState.find((s) => s.id === sessionId)!;
        const updated: AgentChatSessionSummary = {
          ...existing,
          title: body.title ?? existing.title,
          pinned: body.pinned ?? existing.pinned,
          status: body.status ?? existing.status,
          needs_attention: body.needs_attention ?? existing.needs_attention,
          snoozed_until: body.clear_snoozed_until
            ? undefined
            : (body.snoozed_until ?? existing.snoozed_until),
          autonomy_override: body.clear_autonomy_override
            ? undefined
            : (body.autonomy_override ?? existing.autonomy_override),
          updated_at: now,
        };
        chatSessionsState = chatSessionsState.map((s) =>
          s.id === sessionId ? updated : s,
        );
        return updated;
      },
    ),
    postChatMessage: vi.fn<DispatchApiClient["postChatMessage"]>(
      async (sessionId, body) => {
        const existing = chatSessionsState.find((s) => s.id === sessionId)!;
        const prior = chatMessagesBySession[sessionId] ?? [];
        const ownerSeq = prior.length + 1;
        const agentSeq = ownerSeq + 1;
        const ownerMsg: AgentChatMessageItem = {
          id: `cmsg_${sessionId}_${ownerSeq}`,
          session_id: sessionId,
          seq: ownerSeq,
          role: "owner",
          content: body.content,
          status: "completed",
          created_at: now,
        };
        const agentReplyText = `Reply from ${existing.agent_name}: "${body.content}"`;
        const agentMsg: AgentChatMessageItem = {
          id: `cmsg_${sessionId}_${agentSeq}`,
          session_id: sessionId,
          seq: agentSeq,
          role: "agent",
          content: agentReplyText,
          model: existing.agent_model ?? "mock-agent-v1",
          status: "completed",
          created_at: now,
        };
        const updatedMsgs = [...prior, ownerMsg, agentMsg];
        chatMessagesBySession[sessionId] = updatedMsgs;
        const updatedSession: AgentChatSessionSummary = {
          ...existing,
          message_count: updatedMsgs.length,
          last_message_preview: agentReplyText,
          last_message_at: now,
          updated_at: now,
        };
        chatSessionsState = chatSessionsState.map((s) =>
          s.id === sessionId ? updatedSession : s,
        );
        return {
          session: updatedSession,
          owner_message: ownerMsg,
          agent_message: agentMsg,
          assistant_status: "answered",
        };
      },
    ),
    createAgent: vi.fn<DispatchApiClient["createAgent"]>(async (body) => {
      const agent: AgentsTeamsResponse["agents"][number] = {
        id: "agent_created",
        org_id: body.org_id ?? "org_acme",
        team_id: body.team_id,
        team_name: "Core Engineering",
        name: body.name,
        role: body.role,
        runtime: body.runtime_kind,
        host_id: body.host_id ?? undefined,
        reports_to: body.reports_to ?? undefined,
        direct_report_ids: [],
        status: "active",
        chat_autonomy_mode: body.chat_autonomy_mode ?? "approval_required",
        presence: "idle",
        model: body.model ?? undefined,
        profile: body.profile ?? undefined,
        credential_grants: [],
        execution_permissions: [],
        tokens: [],
      };
      agentsState = { ...agentsState, agents: [...agentsState.agents, agent] };
      return agent;
    }),
    listChatProviders: vi.fn<DispatchApiClient["listChatProviders"]>(
      async () => ({ providers: [] }),
    ),
    listProviders: vi.fn<DispatchApiClient["listProviders"]>(async () => ({
      org_id: "org_demo",
      providers: providersState.map((p) => ({ ...p })),
    })),
    updateProvider: vi.fn<DispatchApiClient["updateProvider"]>(
      async (runtimeKind, body) => {
        providersState = providersState.map((item) => {
          if (item.runtime_kind !== runtimeKind) return item;
          const nextMode = body.mode ?? item.mode;
          const isCloud = runtimeKind === "cursor_cloud" && nextMode === "cloud_api";
          return {
            ...item,
            mode: nextMode,
            binary_path: body.clear_binary_path
              ? undefined
              : (body.binary_path ?? item.binary_path),
            ws_url: body.clear_ws_url ? undefined : (body.ws_url ?? item.ws_url),
            api_base_url: body.api_base_url ?? item.api_base_url,
            app_data_dir: body.clear_app_data_dir
              ? undefined
              : (body.app_data_dir ?? item.app_data_dir),
            inherit_user_home:
              body.inherit_user_home ?? item.inherit_user_home,
            has_saved_secret: body.clear_secret
              ? false
              : body.secret
                ? true
                : item.has_saved_secret,
            supports_browser_auth: !isCloud && nextMode !== "external_ws",
            capabilities: isCloud
              ? {
                  supports_streaming: false,
                  supports_session_resume: true,
                  supports_mcp: false,
                  supports_steer: false,
                  supports_interrupt: true,
                  supports_worktree_edits: false,
                  supports_live_approvals: false,
                }
              : item.capabilities,
            status:
              isCloud && (body.secret || item.has_saved_secret)
                ? "connected"
                : item.status,
          };
        });
        return {
          ...providersState.find((p) => p.runtime_kind === runtimeKind)!,
        };
      },
    ),
    startProviderAuth: vi.fn<DispatchApiClient["startProviderAuth"]>(
      async (runtimeKind) => {
        const snap: ProviderAuthSessionSnapshot = {
          session_id: `pauth_${runtimeKind}_1`,
          runtime_kind: runtimeKind,
          status:
            runtimeKind === "antigravity"
              ? "awaiting_code"
              : "awaiting_browser",
          auth_url:
            runtimeKind === "antigravity"
              ? "https://accounts.google.com/o/oauth2/v2/auth?client_id=demo"
              : runtimeKind === "codex"
                ? "https://auth.openai.com/codex/device"
                : "https://cursor.com/login/device",
          device_code: runtimeKind === "codex" ? "ABCD-1234" : undefined,
          needs_code_input: runtimeKind === "antigravity",
          started_at: now,
          updated_at: now,
          expires_at: now,
        };
        authSessionsState.set(runtimeKind, snap);
        return { ...snap };
      },
    ),
    getProviderAuthStatus: vi.fn<DispatchApiClient["getProviderAuthStatus"]>(
      async (runtimeKind) => ({
        runtime_kind: runtimeKind,
        session: authSessionsState.get(runtimeKind) ?? undefined,
      }),
    ),
    submitProviderAuthCode: vi.fn<DispatchApiClient["submitProviderAuthCode"]>(
      async (runtimeKind) => {
        const existing = authSessionsState.get(runtimeKind);
        const completed: ProviderAuthSessionSnapshot = {
          ...(existing ?? {
            session_id: `pauth_${runtimeKind}_1`,
            runtime_kind: runtimeKind,
            needs_code_input: true,
            started_at: now,
            expires_at: now,
          }),
          status: "completed",
          updated_at: now,
        };
        authSessionsState.set(runtimeKind, completed);
        providersState = providersState.map((p) =>
          p.runtime_kind === runtimeKind
            ? { ...p, status: "connected", last_verified_at: now }
            : p,
        );
        return { ...completed };
      },
    ),
    cancelProviderAuth: vi.fn<DispatchApiClient["cancelProviderAuth"]>(
      async (runtimeKind) => {
        const existing = authSessionsState.get(runtimeKind);
        const cancelled: ProviderAuthSessionSnapshot = {
          ...(existing ?? {
            session_id: `pauth_${runtimeKind}_1`,
            runtime_kind: runtimeKind,
            needs_code_input: false,
            started_at: now,
            expires_at: now,
          }),
          status: "cancelled",
          updated_at: now,
        };
        authSessionsState.set(runtimeKind, cancelled);
        return { ...cancelled };
      },
    ),
    testProvider: vi.fn<DispatchApiClient["testProvider"]>(
      async (runtimeKind) => {
        providersState = providersState.map((p) =>
          p.runtime_kind === runtimeKind
            ? {
                ...p,
                status: "connected",
                last_verified_at: now,
                last_error: undefined,
              }
            : p,
        );
        return {
          ...providersState.find((p) => p.runtime_kind === runtimeKind)!,
        };
      },
    ),
    deleteProviderCredentials: vi.fn<
      DispatchApiClient["deleteProviderCredentials"]
    >(async (runtimeKind) => {
      providersState = providersState.map((p) =>
        p.runtime_kind === runtimeKind
          ? {
              ...p,
              status: p.supports_browser_auth ? "auth_required" : "unconfigured",
              has_saved_secret: false,
              account_hint: undefined,
            }
          : p,
      );
      return {
        ...providersState.find((p) => p.runtime_kind === runtimeKind)!,
      };
    }),
    listHosts: vi.fn<DispatchApiClient["listHosts"]>(async () => ({
      org_id: "org_demo",
      hosts: hostsState.map((h) => ({ ...h })),
    })),
    createHostPairingToken: vi.fn<DispatchApiClient["createHostPairingToken"]>(
      async (body) => {
        const label = body.label?.trim();
        const token = "dpair_mock_onetime_token_123";
        const suffix = label ? ` --name '${label}'` : "";
        return {
          pairing_id: "hpair_1",
          token,
          expires_at: "2026-12-13T18:10:00Z",
          command: `dispatch-host link --server https://dispatch.example.test --token ${token}${suffix}`,
        };
      },
    ),
    updateHost: vi.fn<DispatchApiClient["updateHost"]>(async (hostId, body) => {
      hostsState = hostsState.map((h) => {
        if (h.id !== hostId) return h;
        const nextLimit = body.clear_max_concurrent_runs
          ? undefined
          : body.max_concurrent_runs != null
            ? body.max_concurrent_runs
            : h.max_concurrent_runs;
        return {
          ...h,
          name: body.name ?? h.name,
          max_concurrent_runs: nextLimit,
        };
      });
      return { ...hostsState.find((h) => h.id === hostId)! };
    }),
    renameHost: vi.fn<DispatchApiClient["renameHost"]>(async (hostId, body) => {
      hostsState = hostsState.map((h) =>
        h.id === hostId ? { ...h, name: body.name ?? h.name } : h,
      );
      return { ...hostsState.find((h) => h.id === hostId)! };
    }),
    unlinkHost: vi.fn<DispatchApiClient["unlinkHost"]>(async (hostId) => {
      hostsState = hostsState.filter((h) => h.id !== hostId);
      return { host_id: hostId, unlinked: true };
    }),
    getAgentAuth: vi.fn<DispatchApiClient["getAgentAuth"]>(async (agentId) =>
      getOrBuildAgentAuth(agentId),
    ),
    updateAgentAuth: vi.fn<DispatchApiClient["updateAgentAuth"]>(
      async (agentId, body) => {
        const current = getOrBuildAgentAuth(agentId);
        const nextMode = body.mode ?? current.mode;
        const supportsBrowser =
          (current.runtime_kind === "codex" && nextMode === "managed_local") ||
          current.runtime_kind === "antigravity" ||
          (current.runtime_kind === "cursor_cloud" && nextMode === "local_acp");
        const hasSecret = body.clear_secret
          ? false
          : body.secret
            ? true
            : current.has_saved_secret;
        const updated: AgentHarnessAuthItem = {
          ...current,
          mode: nextMode,
          supports_browser_auth: supportsBrowser,
          binary_path: body.clear_binary_path
            ? undefined
            : (body.binary_path ?? current.binary_path),
          ws_url: body.clear_ws_url ? undefined : (body.ws_url ?? current.ws_url),
          api_base_url: body.clear_api_base_url
            ? undefined
            : (body.api_base_url ?? current.api_base_url),
          has_saved_secret: hasSecret,
          status:
            nextMode === "cloud_api" && hasSecret
              ? "connected"
              : current.status,
        };
        agentAuthState.set(agentId, updated);
        return { ...updated };
      },
    ),
    startAgentAuth: vi.fn<DispatchApiClient["startAgentAuth"]>(
      async (agentId) => {
        const current = getOrBuildAgentAuth(agentId);
        const snap: ProviderAuthSessionSnapshot = {
          session_id: `pauth_${agentId}_1`,
          runtime_kind: current.runtime_kind,
          status:
            current.runtime_kind === "antigravity"
              ? "awaiting_code"
              : "awaiting_browser",
          auth_url:
            current.runtime_kind === "antigravity"
              ? "https://accounts.google.com/o/oauth2/v2/auth?client_id=demo"
              : current.runtime_kind === "codex"
                ? "https://auth.openai.com/codex/device"
                : "https://cursor.com/loginDeepControl",
          device_code:
            current.runtime_kind === "codex" ? "ABCD-EFGH" : undefined,
          needs_code_input: current.runtime_kind === "antigravity",
          started_at: now,
          updated_at: now,
          expires_at: "2026-12-13T18:05:00Z",
        };
        agentAuthSessions.set(agentId, snap);
        return snap;
      },
    ),
    getAgentAuthStatus: vi.fn<DispatchApiClient["getAgentAuthStatus"]>(
      async (agentId) => {
        const current = getOrBuildAgentAuth(agentId);
        return {
          agent_id: agentId,
          runtime_kind: current.runtime_kind,
          host_id: current.host_id,
          host_status: current.host_status,
          status: current.status,
          account_hint: current.account_hint,
          session: agentAuthSessions.get(agentId),
        };
      },
    ),
    submitAgentAuthCode: vi.fn<DispatchApiClient["submitAgentAuthCode"]>(
      async (agentId) => {
        const existing = agentAuthSessions.get(agentId);
        const completed: ProviderAuthSessionSnapshot = {
          session_id: existing?.session_id ?? `pauth_${agentId}_1`,
          runtime_kind: existing?.runtime_kind ?? "antigravity",
          status: "completed",
          auth_url: existing?.auth_url,
          needs_code_input: true,
          started_at: now,
          updated_at: now,
          expires_at: "2026-12-13T18:05:00Z",
        };
        agentAuthSessions.set(agentId, completed);
        const current = getOrBuildAgentAuth(agentId);
        agentAuthState.set(agentId, {
          ...current,
          status: "connected",
          account_hint: "agent@example.com",
          last_verified_at: now,
          last_error: undefined,
        });
        return completed;
      },
    ),
    cancelAgentAuth: vi.fn<DispatchApiClient["cancelAgentAuth"]>(
      async (agentId) => {
        const existing = agentAuthSessions.get(agentId);
        const cancelled: ProviderAuthSessionSnapshot = {
          session_id: existing?.session_id ?? `pauth_${agentId}_1`,
          runtime_kind: existing?.runtime_kind ?? "codex",
          status: "cancelled",
          needs_code_input: false,
          started_at: now,
          updated_at: now,
          expires_at: "2026-12-13T18:05:00Z",
        };
        agentAuthSessions.set(agentId, cancelled);
        return cancelled;
      },
    ),
    testAgentAuth: vi.fn<DispatchApiClient["testAgentAuth"]>(async (agentId) => {
      const current = getOrBuildAgentAuth(agentId);
      const next: AgentHarnessAuthItem = {
        ...current,
        status: "connected",
        last_verified_at: now,
        last_error: undefined,
      };
      agentAuthState.set(agentId, next);
      return { ...next };
    }),
    signOutAgentAuth: vi.fn<DispatchApiClient["signOutAgentAuth"]>(
      async (agentId) => {
        const current = getOrBuildAgentAuth(agentId);
        const next: AgentHarnessAuthItem = {
          ...current,
          status: current.supports_browser_auth
            ? "auth_required"
            : "unconfigured",
          has_saved_secret: false,
          account_hint: undefined,
          last_error: undefined,
        };
        agentAuthState.set(agentId, next);
        return { ...next };
      },
    ),
    listAgentModels: vi.fn<DispatchApiClient["listAgentModels"]>(
      async (agentId) => {
        const auth = getOrBuildAgentAuth(agentId);
        const agent = agentsState.agents.find((a) => a.id === agentId);
        const models =
          auth.runtime_kind === "codex"
            ? [
                {
                  id: "gpt-5.3-codex",
                  display_name: "GPT-5.3 Codex",
                  description: "Primary coding model",
                  is_default: true,
                },
                {
                  id: "o4-mini",
                  display_name: "o4-mini",
                  is_default: false,
                },
              ]
            : auth.runtime_kind === "antigravity"
              ? [
                  {
                    id: "gemini-2.5-pro",
                    display_name: "Gemini 2.5 Pro",
                    is_default: true,
                  },
                ]
              : [
                  {
                    id: "claude-4-sonnet",
                    display_name: "Claude 4 Sonnet",
                    is_default: true,
                  },
                ];
        return {
          agent_id: agentId,
          runtime_kind: auth.runtime_kind,
          host_id: auth.host_id,
          host_name: auth.host_name,
          host_status: auth.host_status,
          status:
            auth.host_status === "offline"
              ? "host_offline"
              : auth.status === "connected"
                ? "ok"
                : "auth_required",
          models:
            auth.host_status === "online" && auth.status === "connected"
              ? models
              : [],
          allowlist_active: false,
          current_model: agent?.model,
        };
      },
    ),
    getModelPolicy: vi.fn<DispatchApiClient["getModelPolicy"]>(async () => ({
      org_id: "org_demo",
      policies: [
        { runtime_kind: "codex", allowed_models: [] },
        { runtime_kind: "antigravity", allowed_models: [] },
        { runtime_kind: "cursor_cloud", allowed_models: [] },
      ],
    })),
    updateModelPolicy: vi.fn<DispatchApiClient["updateModelPolicy"]>(
      async (body) => ({
        org_id: "org_demo",
        policies: [
          {
            runtime_kind: "codex",
            allowed_models:
              body.runtime_kind === "codex" ? body.allowed_models : [],
          },
          {
            runtime_kind: "antigravity",
            allowed_models:
              body.runtime_kind === "antigravity" ? body.allowed_models : [],
          },
          {
            runtime_kind: "cursor_cloud",
            allowed_models:
              body.runtime_kind === "cursor_cloud" ? body.allowed_models : [],
          },
        ],
      }),
    ),
    createChatTurn: vi.fn<DispatchApiClient["createChatTurn"]>(
      async (sessionId, body) => {
        const existing = chatSessionsState.find((s) => s.id === sessionId)!;
        const prior = chatMessagesBySession[sessionId] ?? [];
        const ownerSeq = prior.length + 1;
        const agentSeq = ownerSeq + 1;
        const ownerMsg: AgentChatMessageItem = {
          id: `cmsg_${sessionId}_${ownerSeq}`,
          session_id: sessionId,
          seq: ownerSeq,
          role: "owner",
          content: body.content,
          status: "completed",
          created_at: now,
        };
        const agentReplyText = `Reply from ${existing.agent_name}: "${body.content}"`;
        const agentMsg: AgentChatMessageItem = {
          id: `cmsg_${sessionId}_${agentSeq}`,
          session_id: sessionId,
          seq: agentSeq,
          role: "agent",
          content: agentReplyText,
          model: existing.agent_model ?? "mock-agent-v1",
          status: "completed",
          created_at: now,
        };
        const updatedMsgs = [...prior, ownerMsg, agentMsg];
        chatMessagesBySession[sessionId] = updatedMsgs;
        const updatedSession: AgentChatSessionSummary = {
          ...existing,
          message_count: updatedMsgs.length,
          last_message_preview: agentReplyText,
          last_message_at: now,
          updated_at: now,
        };
        chatSessionsState = chatSessionsState.map((s) =>
          s.id === sessionId ? updatedSession : s,
        );
        return {
          session: updatedSession,
          turn: {
            id: `turn_${sessionId}_${ownerSeq}`,
            session_id: sessionId,
            turn_seq: ownerSeq,
            mode: body.mode ?? "send",
            status: "completed",
            owner_message_id: ownerMsg.id,
            agent_message_id: agentMsg.id,
            created_at: now,
            completed_at: now,
          },
          owner_message: ownerMsg,
        };
      },
    ),
    listChatTurns: vi.fn<DispatchApiClient["listChatTurns"]>(
      async (sessionId) => ({ session_id: sessionId, turns: [] }),
    ),
    interruptChatTurn: vi.fn<DispatchApiClient["interruptChatTurn"]>(
      async (sessionId, turnId) => ({
        turn: {
          id: turnId,
          session_id: sessionId,
          turn_seq: 1,
          mode: "send",
          status: "interrupted",
          created_at: new Date().toISOString(),
        },
        interrupt_requested: true,
      }),
    ),
    steerChatTurn: vi.fn<DispatchApiClient["steerChatTurn"]>(
      async (sessionId, turnId, body) => ({
        session: chatSessionsState[0]!,
        target_turn_id: turnId,
        steer_turn: {
          id: "turn_steer_1",
          session_id: sessionId,
          turn_seq: 2,
          mode: "steer",
          status: "completed",
          owner_message_id: "cmsg_steer_1",
          created_at: new Date().toISOString(),
        },
        owner_message: {
          id: "cmsg_steer_1",
          session_id: sessionId,
          seq: 2,
          role: "owner",
          content: body.content,
          status: "completed",
          created_at: new Date().toISOString(),
        },
        delivered: true,
      }),
    ),
    listChatEvents: vi.fn<DispatchApiClient["listChatEvents"]>(
      async (sessionId) => ({
        session_id: sessionId,
        events: [],
        latest_seq: 0,
      }),
    ),
    markChatSessionRead: vi.fn<DispatchApiClient["markChatSessionRead"]>(
      async () => ({ session: chatSessionsState[0]! }),
    ),
    getChatTurnDiff: vi.fn<DispatchApiClient["getChatTurnDiff"]>(
      async (sessionId, turnId) => ({
        session_id: sessionId,
        turn_id: turnId,
        checkpoint_ref: `refs/dispatch/checkpoints/${sessionId}/1`,
        base_ref: "HEAD",
        stat: "",
        unified_diff: "",
        truncated: false,
        redaction_applied: false,
      }),
    ),
    rollbackChatCheckpoint: vi.fn<DispatchApiClient["rollbackChatCheckpoint"]>(
      async (sessionId, turnId) => ({
        session: chatSessionsState[0]!,
        turn_id: turnId,
        checkpoint_ref: `refs/dispatch/checkpoints/${sessionId}/1`,
        restored_commit_sha: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        audit_event_seq: 1,
      }),
    ),
    resolveChatApproval: vi.fn<DispatchApiClient["resolveChatApproval"]>(
      async (sessionId, decisionCardId, body) => ({
        session_id: sessionId,
        decision_card_id: decisionCardId,
        approved: body.approve,
        resolution: body.approve ? "approved" : "rejected",
      }),
    ),
    chatSessionStreamUrl: vi.fn<DispatchApiClient["chatSessionStreamUrl"]>(
      (sessionId) => `/api/v1/chat/sessions/${sessionId}/stream`,
    ),
    chatSessionWsUrl: vi.fn<DispatchApiClient["chatSessionWsUrl"]>(
      (sessionId) => `/api/v1/chat/sessions/${sessionId}/ws`,
    ),
    orgChatStreamUrl: vi.fn<DispatchApiClient["orgChatStreamUrl"]>(
      () => "/api/v1/chat/stream",
    ),
    openChatSessionStream: vi.fn<DispatchApiClient["openChatSessionStream"]>(
      () => ({ close: vi.fn() }),
    ),
    listChatSkills: vi.fn<DispatchApiClient["listChatSkills"]>(async () => ({
      commands: [
        {
          name: "compact",
          description: "Compact conversation context window to free up space",
        },
        {
          name: "skills",
          description: "Browse available skills and slash commands",
        },
      ],
      skills: [],
    })),
    compactChatSession: vi.fn<DispatchApiClient["compactChatSession"]>(
      async (sessionId) => ({
        session:
          chatSessionsState.find((s) => s.id === sessionId) ??
          chatSessionsState[0]!,
        context_usage: {
          used_tokens: 12000,
          max_tokens: 200000,
          percent_used: 6,
          compacted_at: now,
        },
      }),
    ),
    openGlobalChatStream: vi.fn<DispatchApiClient["openGlobalChatStream"]>(
      () => ({ close: vi.fn() }),
    ),
    listCommsRooms: vi.fn<DispatchApiClient["listCommsRooms"]>(async () => ({
      org_id: "org_demo",
      rooms: [],
    })),
    createCommsRoom: vi.fn<DispatchApiClient["createCommsRoom"]>(
      async (body) => ({
        room: {
          id: "room_created_1",
          org_id: body.org_id ?? "org_demo",
          title: body.title,
          topic: body.topic ?? "",
          kind: "intra_team",
          status: "active",
          created_by_owner: true,
          turn_count: 0,
          turn_limit: body.turn_limit ?? 20,
          participants: [],
          message_count: 0,
          active_turn_count: 0,
          created_at: now,
          updated_at: now,
        },
        participants: [],
        messages: [],
        turns: [],
        events: [],
      }),
    ),
    getCommsRoomDetail: vi.fn<DispatchApiClient["getCommsRoomDetail"]>(
      async (roomId) => ({
        room: {
          id: roomId,
          org_id: "org_demo",
          title: "Room",
          topic: "",
          kind: "intra_team",
          status: "active",
          created_by_owner: true,
          turn_count: 0,
          turn_limit: 20,
          participants: [],
          message_count: 0,
          active_turn_count: 0,
          created_at: now,
          updated_at: now,
        },
        participants: [],
        messages: [],
        turns: [],
        events: [],
      }),
    ),
    postCommsRoomMessage: vi.fn<DispatchApiClient["postCommsRoomMessage"]>(
      async (roomId, body) => ({
        room: {
          id: roomId,
          org_id: "org_demo",
          title: "Room",
          topic: "",
          kind: "intra_team",
          status: "active",
          created_by_owner: true,
          turn_count: 0,
          turn_limit: 20,
          participants: [],
          message_count: 1,
          active_turn_count: 0,
          created_at: now,
          updated_at: now,
        },
        message: {
          id: "rmsg_1",
          room_id: roomId,
          seq: 1,
          sender_kind: "owner",
          sender_name: "Owner",
          content: body.content,
          mentioned_agent_ids: body.mentioned_agent_ids ?? [],
          created_at: now,
        },
        enqueued_turns: [],
        auto_paused: false,
      }),
    ),
    pauseCommsRoom: vi.fn<DispatchApiClient["pauseCommsRoom"]>(
      async (roomId) => ({
        room: {
          id: roomId,
          org_id: "org_demo",
          title: "Room",
          topic: "",
          kind: "intra_team",
          status: "paused",
          created_by_owner: true,
          turn_count: 0,
          turn_limit: 20,
          participants: [],
          message_count: 0,
          active_turn_count: 0,
          created_at: now,
          updated_at: now,
        },
        interrupted_active_turn: false,
        cancelled_queued_turns: 0,
      }),
    ),
    continueCommsRoom: vi.fn<DispatchApiClient["continueCommsRoom"]>(
      async (roomId) => ({
        room: {
          id: roomId,
          org_id: "org_demo",
          title: "Room",
          topic: "",
          kind: "intra_team",
          status: "active",
          created_by_owner: true,
          turn_count: 0,
          turn_limit: 20,
          participants: [],
          message_count: 0,
          active_turn_count: 0,
          created_at: now,
          updated_at: now,
        },
        interrupted_active_turn: false,
        cancelled_queued_turns: 0,
      }),
    ),
    closeCommsRoom: vi.fn<DispatchApiClient["closeCommsRoom"]>(
      async (roomId) => ({
        room: {
          id: roomId,
          org_id: "org_demo",
          title: "Room",
          topic: "",
          kind: "intra_team",
          status: "closed",
          created_by_owner: true,
          turn_count: 0,
          turn_limit: 20,
          participants: [],
          message_count: 0,
          active_turn_count: 0,
          created_at: now,
          updated_at: now,
          closed_at: now,
        },
        interrupted_active_turn: false,
        cancelled_queued_turns: 0,
      }),
    ),
    resolveCommsRoomApproval: vi.fn<
      DispatchApiClient["resolveCommsRoomApproval"]
    >(async (roomId, cardId, body) => ({
      room_id: roomId,
      decision_card_id: cardId,
      approved: body.approve,
      resolution: body.approve ? "approved" : "rejected",
    })),
    inviteCommsRoomParticipant: vi.fn<
      DispatchApiClient["inviteCommsRoomParticipant"]
    >(async (roomId, body) => ({
      room_id: roomId,
      agent_id: body.agent_id,
      agent_name: "Agent",
      agent_role: "Engineer",
      team_id: "team_eng",
      team_name: "Engineering",
      is_team_lead: false,
      status: "active",
      invited_by_owner: true,
      joined_at: now,
    })),
    commsEventsStreamUrl: vi.fn<DispatchApiClient["commsEventsStreamUrl"]>(
      () => "/api/v1/comms/events/stream",
    ),
    openCommsEventsStream: vi.fn<DispatchApiClient["openCommsEventsStream"]>(
      () => ({ close: vi.fn() }),
    ),
  };

  return { client, transitionTicketStage, stopTicket, createTicket };
}

describe("Atlas Shell, Dashboard, and 6-Column Kanban Board", () => {
  it("renders Dashboard with Attention Required, 3-runtime Agent Pulse, and clean AI drawer metadata", async () => {
    const user = userEvent.setup();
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
    expect(
      within(pulse).getByText("Build owner workspace API"),
    ).toBeInTheDocument();
    expect(within(pulse).getAllByText("Codex").length).toBeGreaterThanOrEqual(
      1,
    );
    expect(within(pulse).getByText("CursorCloud")).toBeInTheDocument();
    expect(within(pulse).getByText("Antigravity")).toBeInTheDocument();

    // Dashboard renders Workspace products exactly once (not duplicated across columns)
    expect(
      screen.getAllByRole("region", { name: "Workspace products" }),
    ).toHaveLength(1);

    // Active Projects is intentionally omitted from Dashboard (lives in /projects)
    expect(
      screen.queryByRole("region", { name: "Active Projects" }),
    ).not.toBeInTheDocument();

    // AI drawer starts closed by default; opening it renders formatted fractional
    // guardrail minutes (90s -> 1m 30s) and resizer with aria-controls & aria-valuetext
    expect(
      screen.queryByRole("complementary", { name: "AI Assistant panel" }),
    ).not.toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: /AI/ }));
    const resizer = await screen.findByRole("separator", {
      name: "Resize AI panel",
    });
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
    // Backlog column is hidden by default until toggled on (or enabled in Settings)
    const shownColumns = () =>
      within(board)
        .getAllByRole("region", { name: / column$/ })
        .map((column) => column.getAttribute("aria-label"));
    const defaultColumns = [
      "Ready column",
      "Blocked column",
      "In Progress column",
      "In Review column",
      "Done column",
    ];
    expect(shownColumns()).toEqual(defaultColumns);

    // Toggling Backlog reveals the Backlog column
    await user.click(screen.getByRole("switch", { name: /^Backlog/ }));
    expect(shownColumns()).toEqual(["Backlog column", ...defaultColumns]);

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

    // Open ticket detail pane and trigger Halt Ticket
    await user.click(
      screen.getByRole("button", { name: "Build owner workspace API" }),
    );
    const detailPane = await screen.findByRole("complementary", {
      name: "Ticket detail pane",
    });
    await user.click(
      within(detailPane).getByRole("button", { name: "Halt Ticket" }),
    );
    const stopDialog = await screen.findByRole("dialog");
    await user.click(
      within(stopDialog).getByRole("button", { name: "Confirm Halt Ticket" }),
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
            product_id: "prod_core",
            project_id: "proj_1",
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
      initialEntries: ["/board?stage=in_progress&projectId=proj_1"],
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
      expect(screen.getByLabelText("Filter by project")).toHaveValue("");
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
      within(detailPane).getByRole("button", { name: "Halt Ticket" }),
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

    // 3. A saved view's filters apply, and its pill is highlighted, until external navigation
    // resets them. BoardView has no aria-pressed on its pills yet, so only the class says which
    // view is active.
    const blockedOnly = screen.getByRole("button", { name: "Blocked only" });
    expect(blockedOnly).toHaveAttribute("aria-pressed", "false");
    const savedViewBtn = await screen.findByRole("button", {
      name: "Blocked Triage",
    });
    await user.click(savedViewBtn);
    await waitFor(() => {
      expect(blockedOnly).toHaveAttribute("aria-pressed", "true");
      expect(savedViewBtn.closest(".saved-view-pill")).toHaveClass("active");
    });

    const nav = screen.getByRole("navigation", { name: "Primary navigation" });
    await user.click(within(nav).getByRole("link", { name: "Board" }));
    await waitFor(() => {
      expect(blockedOnly).toHaveAttribute("aria-pressed", "false");
      expect(savedViewBtn.closest(".saved-view-pill")).not.toHaveClass(
        "active",
      );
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

    // Saving a view while searchDraft is present applies the draft too, so the board shows
    // exactly what the new view was saved with and the new view stays active
    await user.click(screen.getByRole("button", { name: "+ Save View" }));
    await user.type(screen.getByLabelText("Saved view name"), "OIDC Code");
    await user.click(screen.getByRole("button", { name: "Save" }));
    const createdViewBtn = await screen.findByRole("button", {
      name: "OIDC Code",
    });
    expect(client.createSavedView).toHaveBeenCalledWith(
      expect.objectContaining({
        name: "OIDC Code",
        filters: expect.objectContaining({ kind: "code", q: "OIDC" }),
      }),
    );
    await waitFor(() => {
      const shown = new URLSearchParams(boardHistory.location.search);
      expect(shown.get("kind")).toBe("code");
      expect(shown.get("q")).toBe("OIDC");
      // BoardView has no aria-pressed on its pills yet, so only the class says this.
      expect(createdViewBtn.closest(".saved-view-pill")).toHaveClass("active");
    });
    expect(filterInput).toHaveValue("OIDC");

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
    // The restored draft is still unsaved, so closing asks before dropping it.
    await user.click(within(reopenedPane).getByRole("button", { name: "Close" }));
    await user.click(screen.getByRole("button", { name: "Discard" }));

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

  it("renders Decision Inbox structured card fields and resolves via Choose alternative", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();
    const history = createMemoryHistory({ initialEntries: ["/inbox"] });

    render(<App apiClient={client} history={history} />);

    expect(
      await screen.findByRole("heading", { name: "Decision Inbox" }),
    ).toBeInTheDocument();
    const card = await screen.findByRole("region", {
      name: "Decision Card: Approve OIDC callback origin list",
    });

    // Default view answers: what is asked, what is recommended, which buttons to press.
    expect(
      within(card).getByText(
        "Owner approval required to add a new callback origin.",
      ),
    ).toBeVisible();
    expect(
      within(card).getByRole("heading", { name: "Recommended approach" }),
    ).toBeVisible();
    expect(
      within(card).getByText("Approve https://app.example.com first."),
    ).toBeVisible();
    for (const name of [
      "Accept",
      "Choose alternative",
      "Request changes",
      "Ask a question",
    ]) {
      expect(within(card).getByRole("button", { name })).toBeVisible();
    }

    // The question the agent asked is part of the default view, and shown only once.
    expect(
      within(card).getByText("Which callback origin should be added first?"),
    ).toBeVisible();

    // Secondary brief fields stay collapsed until asked for.
    const impact = within(card).getByText(
      "Unblocks OIDC callback verification ticket.",
    );
    const evidence = within(card).getByText("oidc-callback-audit.log");
    expect(impact).not.toBeVisible();
    expect(evidence).not.toBeVisible();
    expect(
      within(card).getByText("Impact, 1 evidence item, linked ticket"),
    ).toBeVisible();
    await user.click(within(card).getByText("Details and context"));
    expect(impact).toBeVisible();
    expect(evidence).toBeVisible();
    expect(
      within(card).getByText("Restores blocked ticket to Ready."),
    ).toBeVisible();
    expect(
      within(card).getByRole("button", {
        name: "Verify OIDC callback origins",
      }),
    ).toBeVisible();

    // Choosing an alternative opens a picker; nothing is submitted without a choice.
    await user.click(
      within(card).getByRole("button", { name: "Choose alternative" }),
    );
    expect(
      within(card).queryByRole("button", { name: "Accept" }),
    ).not.toBeInTheDocument();
    expect(
      within(card).getByRole("button", { name: "Submit alternative" }),
    ).toBeDisabled();
    await user.click(
      within(card).getByRole("radio", { name: "https://staging.example.com" }),
    );
    expect(client.resolveInboxCard).not.toHaveBeenCalled();
    await user.click(
      within(card).getByRole("button", { name: "Submit alternative" }),
    );

    await waitFor(() => {
      expect(client.resolveInboxCard).toHaveBeenCalledWith("card_inbox_1", {
        action: "choose_alternative",
        selected_option: "https://staging.example.com",
        note: undefined,
        terminal_outcome: undefined,
      });
    });
    expect(await screen.findByRole("status")).toHaveTextContent(
      "Alternative Chosen",
    );
  });

  it("requires a note for change requests, never sends a cancelled note with Accept, and sends an explicit Accept note", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();
    render(
      <App
        apiClient={client}
        history={createMemoryHistory({ initialEntries: ["/inbox"] })}
      />,
    );
    const card = await screen.findByRole("region", {
      name: "Decision Card: Approve OIDC callback origin list",
    });

    await user.click(
      within(card).getByRole("button", { name: "Request changes" }),
    );
    const changes = within(card).getByLabelText("What should change?");
    await waitFor(() => expect(changes).toHaveFocus());
    await user.click(
      within(card).getByRole("button", { name: "Send change request" }),
    );
    expect(within(card).getByRole("alert")).toHaveTextContent(
      "Describe the changes you want before sending.",
    );
    expect(client.resolveInboxCard).not.toHaveBeenCalled();

    // Escape backs out, clears the error, and returns focus to the trigger.
    await user.type(changes, "Use the staging origin{Escape}");
    await waitFor(() =>
      expect(
        within(card).getByRole("button", { name: "Request changes" }),
      ).toHaveFocus(),
    );
    expect(within(card).queryByRole("alert")).not.toBeInTheDocument();

    vi.mocked(client.resolveInboxCard).mockRejectedValueOnce(
      new ApiError(503, "unavailable", "Try again shortly."),
    );
    await user.click(within(card).getByRole("button", { name: "Accept" }));
    await waitFor(() =>
      expect(client.resolveInboxCard).toHaveBeenLastCalledWith(
        "card_inbox_1",
        expect.objectContaining({ action: "accept", note: undefined }),
      ),
    );
    expect(await within(card).findByRole("alert")).toHaveTextContent(
      "Try again shortly.",
    );

    await user.click(within(card).getByRole("button", { name: "Add a note" }));
    const note = within(card).getByLabelText("Note (optional)");
    await user.clear(note);
    await user.type(note, "Ship it after standup");
    await user.click(within(card).getByRole("button", { name: "Accept" }));
    await waitFor(() =>
      expect(client.resolveInboxCard).toHaveBeenLastCalledWith(
        "card_inbox_1",
        expect.objectContaining({
          action: "accept",
          note: "Ship it after standup",
        }),
      ),
    );
  });

  it("keeps the Accept note and reply drafts separate when a reply is cancelled", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();
    vi.mocked(client.resolveInboxCard).mockRejectedValue(
      new ApiError(503, "unavailable", "Try again shortly."),
    );
    render(
      <App
        apiClient={client}
        history={createMemoryHistory({ initialEntries: ["/inbox"] })}
      />,
    );
    const card = await screen.findByRole("region", {
      name: "Decision Card: Approve OIDC callback origin list",
    });
    const press = (name: string) =>
      user.click(within(card).getByRole("button", { name }));

    await press("Add a note");
    await user.type(
      within(card).getByLabelText("Note (optional)"),
      "Ship it after standup",
    );
    await press("Ask a question");
    const question = within(card).getByLabelText("What do you want to know?");
    expect(question).toHaveValue("");
    await user.type(question, "Is staging affected?{Escape}");

    // The acceptance note survives; the cancelled question is gone everywhere.
    expect(within(card).getByLabelText("Note (optional)")).toHaveValue(
      "Ship it after standup",
    );
    await press("Accept");
    await waitFor(() =>
      expect(client.resolveInboxCard).toHaveBeenLastCalledWith(
        "card_inbox_1",
        expect.objectContaining({
          action: "accept",
          note: "Ship it after standup",
        }),
      ),
    );
    await within(card).findByRole("alert");

    await press("Request changes");
    expect(within(card).queryByRole("alert")).not.toBeInTheDocument();
    expect(within(card).getByLabelText("What should change?")).toHaveValue("");
    await press("Cancel");

    // Removing the note discards it rather than hiding it.
    await press("Remove note");
    await press("Add a note");
    expect(within(card).getByLabelText("Note (optional)")).toHaveValue("");
    await press("Accept");
    await waitFor(() =>
      expect(client.resolveInboxCard).toHaveBeenLastCalledWith(
        "card_inbox_1",
        expect.objectContaining({ action: "accept", note: undefined }),
      ),
    );
  });

  it.each([
    ["one option", ["Yes"]],
    ["several options", ["Yes", "No"]],
  ])(
    "requires an explicit alternative on every open with %s",
    async (_label, options) => {
      const user = userEvent.setup();
      const { client } = createMockClient();
      const inbox = await client.listInbox({ status: "pending" });
      vi.mocked(client.listInbox).mockResolvedValue({
        ...inbox,
        cards: inbox.cards.map((c) => ({ ...c, options })),
      });
      render(
        <App
          apiClient={client}
          history={createMemoryHistory({ initialEntries: ["/inbox"] })}
        />,
      );
      const card = await screen.findByRole("region", {
        name: "Decision Card: Approve OIDC callback origin list",
      });

      // The second pass proves a cancelled choice is not remembered.
      for (const close of ["Cancel", "Submit alternative"]) {
        await user.click(
          within(card).getByRole("button", { name: "Choose alternative" }),
        );
        const submit = within(card).getByRole("button", {
          name: "Submit alternative",
        });
        expect(submit).toBeDisabled();
        for (const radio of within(card).getAllByRole("radio")) {
          expect(radio).not.toBeChecked();
        }
        await user.click(within(card).getByRole("radio", { name: "Yes" }));
        expect(submit).toBeEnabled();
        expect(client.resolveInboxCard).not.toHaveBeenCalled();
        await user.click(within(card).getByRole("button", { name: close }));
      }
      await waitFor(() =>
        expect(client.resolveInboxCard).toHaveBeenCalledWith(
          "card_inbox_1",
          expect.objectContaining({
            action: "choose_alternative",
            selected_option: "Yes",
          }),
        ),
      );
    },
  );

  it.each([
    ["the title", { title: "Which callback origin should be added first?" }],
    [
      "the reason",
      {
        why_you:
          "Agent requested owner clarification: Which callback origin should be added first?",
      },
    ],
  ])(
    "does not repeat a Decision Card question already stated in %s",
    async (_label, overrides) => {
      const { client } = createMockClient();
      const inbox = await client.listInbox({ status: "pending" });
      vi.mocked(client.listInbox).mockResolvedValue({
        ...inbox,
        cards: inbox.cards.map((c) => ({ ...c, ...overrides })),
      });
      render(
        <App
          apiClient={client}
          history={createMemoryHistory({ initialEntries: ["/inbox"] })}
        />,
      );
      const card = await screen.findByRole("region", {
        name: /^Decision Card:/,
      });
      expect(
        within(card).getAllByText(/Which callback origin should be added/),
      ).toHaveLength(1);
    },
  );

  it("renders Agents & Teams, edits runtime config, rotates one-time token (scrubbing on close), and submits roster request", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();
    const history = createMemoryHistory({ initialEntries: ["/agents"] });

    render(<App apiClient={client} history={history} />);

    expect(
      await screen.findByRole("heading", { name: "Agents & Teams" }),
    ).toBeInTheDocument();
    expect(await screen.findByText("Core Platform")).toBeInTheDocument();

    // Edit runtime config + rename on Antigravity Planner
    const plannerCard = screen.getByRole("article", {
      name: "Agent Antigravity Planner",
    });
    await user.click(
      within(plannerCard).getByRole("button", { name: "Configure" }),
    );
    const nameInput = agentSettings().getByLabelText("Name");
    await user.clear(nameInput);
    await user.type(nameInput, "Codex Planner");
    await user.selectOptions(
      agentSettings().getByLabelText("Role"),
      "Engineer",
    );
    await user.selectOptions(
      agentSettings().getByLabelText("Harness"),
      "codex",
    );
    await user.click(
      agentSettings().getByRole("button", { name: "Save Config" }),
    );

    await waitFor(() => {
      expect(client.updateAgentConfig).toHaveBeenCalledWith(
        "agent_antigravity",
        expect.objectContaining({
          name: "Codex Planner",
          role: "Engineer",
          runtime_kind: "codex",
        }),
      );
    });

    // Agent cards must not expose manual Worker Token rotation controls
    const codexCard = screen.getByRole("article", {
      name: "Agent Codex Builder",
    });
    expect(
      within(codexCard).queryByRole("button", { name: "Rotate Worker Token" }),
    ).not.toBeInTheDocument();

    // Hire a new agent directly via POST /api/v1/agents
    await user.click(screen.getByRole("button", { name: "Hire Agent" }));
    const hireDialog = await screen.findByRole("dialog", {
      name: "Hire Agent",
    });
    await user.type(
      within(hireDialog).getByLabelText("Name"),
      "Release Verifier",
    );
    await user.selectOptions(within(hireDialog).getByLabelText("Role"), "QA");
    await user.click(
      within(hireDialog).getByRole("button", { name: "Hire Agent" }),
    );
    await waitFor(() => {
      expect(client.createAgent).toHaveBeenCalledWith(
        expect.objectContaining({
          name: "Release Verifier",
          role: "QA",
          runtime_kind: "codex",
        }),
      );
    });
    expect(await screen.findByText(/Hired/)).toBeInTheDocument();
  });

  it("renders Projects & Routines, creates a project, triggers Stop Project, and toggles a routine", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();
    const history = createMemoryHistory({ initialEntries: ["/projects"] });

    render(<App apiClient={client} history={history} />);

    expect(
      await screen.findByRole("heading", { name: "Projects" }),
    ).toBeInTheDocument();
    expect(await screen.findByText("Ship Kanban Workspace")).toBeInTheDocument();

    // Halt Project confirmation modal
    await user.click(screen.getByRole("button", { name: "Halt Project" }));
    const stopDialog = await screen.findByRole("dialog");
    await user.type(
      within(stopDialog).getByLabelText("Reason"),
      "Freeze for release verification",
    );
    await user.click(
      within(stopDialog).getByRole("button", { name: "Confirm Halt Project" }),
    );
    await waitFor(() => {
      expect(client.stopProject).toHaveBeenCalledWith("proj_1", {
        reason: "Freeze for release verification",
      });
    });

    // Resume halted project directly from UI
    await user.click(
      await screen.findByRole("button", { name: "Resume Project" }),
    );
    await waitFor(() => {
      expect(client.resumeProject).toHaveBeenCalledWith("proj_1");
    });

    // Navigate to dedicated Routines view and pause routine
    await user.click(screen.getByRole("link", { name: "Routines" }));
    expect(
      await screen.findByRole("heading", { name: "Routines" }),
    ).toBeInTheDocument();
    expect(await screen.findByText("Weekday PR Audit")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Pause" }));
    await waitFor(() => {
      expect(client.updateRoutine).toHaveBeenCalledWith("rtn_1", {
        enabled: false,
      });
    });
  });

  it("renders Products overview and edits attached policy in the secondary Policy & Safety drawer", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();
    const history = createMemoryHistory({ initialEntries: ["/products"] });

    render(<App apiClient={client} history={history} />);

    expect(
      await screen.findByRole("heading", { name: "Products" }),
    ).toBeInTheDocument();
    expect(
      await screen.findByRole("heading", { name: "Dispatch Core" }),
    ).toBeInTheDocument();
    expect(screen.getByText("1 blocked")).toBeInTheDocument();
    // Policy checkboxes stay tucked out of the primary face until Policy & Safety is opened.
    expect(
      screen.queryByLabelText("Auto-merge opt-in for acme/dispatch"),
    ).not.toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Policy & Safety" }));
    const autoMergeToggle = await screen.findByLabelText(
      "Auto-merge opt-in for acme/dispatch",
    );
    await user.click(autoMergeToggle);
    await user.click(screen.getByRole("button", { name: "Save Policy" }));

    await waitFor(() => {
      expect(client.updateProductPolicy).toHaveBeenCalledWith(
        "prod_core",
        expect.objectContaining({
          allowed_repositories: ["acme/dispatch"],
          auto_merge_repositories: ["acme/dispatch"],
        }),
      );
    });
  });

  it("renders Settings status cards and updates per-Linear-team 6-stage mappings", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();
    const history = createMemoryHistory({ initialEntries: ["/settings"] });

    render(<App apiClient={client} history={history} />);

    expect(
      await screen.findByRole("heading", { name: "Settings" }),
    ).toBeInTheDocument();
    expect(
      screen.getByRole("heading", { name: "Workspace Preferences" }),
    ).toBeInTheDocument();

    // System & Auth tab shows OIDC, Guardrail Defaults, and Central Writing Pipeline
    await user.click(screen.getByRole("tab", { name: /System & Auth/i }));
    expect(await screen.findByText("OIDC & Auth Status")).toBeInTheDocument();
    expect(screen.getByText("Central Writing Pipeline")).toBeInTheDocument();
    expect(screen.getByText("clarity → tone")).toBeInTheDocument();

    // Linear Sync tab edits per-team 6-stage mappings
    await user.click(screen.getByRole("tab", { name: /Linear Sync/i }));
    await user.type(
      await screen.findByLabelText("CORE Ready Linear state ID"),
      "st_2",
    );
    await user.type(
      screen.getByLabelText("CORE Ready Linear state name"),
      "Todo",
    );
    await user.type(
      screen.getByLabelText("CORE Ready Linear state type"),
      "unstarted",
    );
    await user.click(screen.getByRole("button", { name: "Save Mappings" }));

    await waitFor(() => {
      expect(client.updateLinearMappings).toHaveBeenCalledWith(
        "team_core",
        expect.objectContaining({
          mappings: expect.arrayContaining([
            expect.objectContaining({
              stage: "ready",
              linear_state_id: "st_2",
              linear_state_name: "Todo",
              linear_state_type: "unstarted",
            }),
          ]),
        }),
      );
    });
  });

  it("wires live AI Assistant panel chat with route context and handles GlobalSearch Escape on empty input", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();
    const history = createMemoryHistory({
      initialEntries: ["/board?ticket=tkt_active_1"],
    });

    render(<App apiClient={client} history={history} />);

    // GlobalSearch Escape blurs even when input is empty (pre-debounce)
    const searchInput = await screen.findByLabelText("Global search");
    await user.click(searchInput);
    expect(document.activeElement).toBe(searchInput);
    await user.keyboard("{Escape}");
    expect(document.activeElement).not.toBe(searchInput);

    // Open the live AI Assistant panel and send a message
    await user.click(screen.getByRole("button", { name: /AI/ }));
    const aiInput = await screen.findByLabelText("Ask Workspace AI");
    await user.type(aiInput, "What is blocking this sprint?");
    await user.click(screen.getByRole("button", { name: "Send" }));

    await waitFor(() => {
      expect(client.sendAiChat).toHaveBeenCalledWith(
        expect.objectContaining({
          message: "What is blocking this sprint?",
          context: expect.objectContaining({
            route: "/board",
            ticket_id: "tkt_active_1",
          }),
        }),
      );
    });
    expect(
      await screen.findByText(
        'Grounded answer for "What is blocking this sprint?" on /board',
      ),
    ).toBeInTheDocument();
  });

  it("consolidates overlapping linked attention items into single actionable rows on DashboardView", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();
    const baseDashboard = await client.getDashboard();
    vi.mocked(client.getDashboard).mockResolvedValueOnce({
      ...baseDashboard,
      attention: {
        ...baseDashboard.attention,
        total_attention_count: 3,
        blocked_tickets: 1,
        pending_decisions: 1,
        pending_questions: 1,
        items: [
          {
            id: "blocked:tkt_auth",
            kind: "blocked_ticket",
            severity: "high",
            title: "Enable OIDC redirects",
            summary:
              "Awaiting owner decision — Owner: owner · Next: Answer in Inbox",
            product_id: "prod_core",
            project_id: "proj_1",
            ticket_id: "tkt_auth",
          },
          {
            id: "decision:card_oidc",
            kind: "pending_decision",
            severity: "high",
            title: "Confirm OIDC callback policy",
            summary: "Pending owner decision card in Inbox.",
            product_id: "prod_core",
            project_id: "proj_1",
            ticket_id: "tkt_auth",
            decision_card_id: "card_oidc",
          },
          {
            id: "question:q_oidc",
            kind: "pending_question",
            severity: "medium",
            title: "Allow preview wildcard origins?",
            summary: "Clarification requested by agent_agy",
            product_id: "prod_core",
            project_id: "proj_1",
            ticket_id: "tkt_auth",
            decision_card_id: "card_oidc",
          },
        ],
      },
    });
    const history = createMemoryHistory({ initialEntries: ["/dashboard"] });

    render(<App apiClient={client} history={history} />);

    const attention = await screen.findByRole("region", {
      name: "Attention Required",
    });
    const rows = within(attention).getAllByRole("listitem");
    expect(rows).toHaveLength(1);
    const firstRow = rows[0]!;
    expect(
      within(firstRow).getByText("Confirm OIDC callback policy"),
    ).toBeInTheDocument();
    expect(within(firstRow).getByText("Blocks ticket")).toBeInTheDocument();

    // Clicking a decision-backed attention row routes straight to Inbox
    await user.click(firstRow);
    expect(history.location.pathname).toBe("/inbox");
  });

  it("enforces Round-1 UI safeguards: explicit hold outcome, Roster hidden-field omission, Routine project switch & errors, and dirty-state preservation", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();
    const { ApiError } = await import("./api/client");

    // 1. Unknown-outcome hold card requires explicit terminal outcome selection before Reconcile Hold,
    //    and Ask a question sends NO terminal_outcome and keeps the card pending.
    vi.mocked(client.listInbox).mockResolvedValue({
      org_id: "org_acme",
      pending_count: 1,
      resolved_count: 0,
      total: 1,
      cards: [
        {
          id: "card_hold_ui_1",
          org_id: "org_acme",
          product_id: "prod_dispatch",
          title: "Unknown-outcome execution hold",
          kind: "escalation_hold_resolution",
          status: "pending",
          why_you: "Execution lost transport before reporting a terminal state.",
          recommendation: "Confirm remote state and reconcile hold.",
          evidence: [],
          impact: "Ownership locks remain held.",
          after_your_answer: "Reconciles execution and releases locks.",
          options: [],
          is_unknown_outcome_hold: true,
          follow_up_questions: [],
          created_at: "2026-12-12T10:00:00Z",
        },
      ],
    });
    vi.mocked(client.resolveInboxCard).mockResolvedValueOnce({
      card: {
        id: "card_hold_ui_1",
        org_id: "org_acme",
        product_id: "prod_dispatch",
        title: "Unknown-outcome execution hold",
        kind: "escalation_hold_resolution",
        status: "pending",
        why_you: "Execution lost transport before reporting a terminal state.",
        recommendation: "Confirm remote state and reconcile hold.",
        evidence: [],
        impact: "Ownership locks remain held.",
        after_your_answer: "Reconciles execution and releases locks.",
        options: [],
        is_unknown_outcome_hold: true,
        follow_up_questions: [
          {
            asked_by: "owner_1",
            question: "Did the worker exit?",
            asked_at: "2026-12-12T10:05:00Z",
          },
        ],
        created_at: "2026-12-12T10:00:00Z",
      },
      answered_questions: 0,
      ticket_unblocked: false,
    });

    const inboxHistory = createMemoryHistory({ initialEntries: ["/inbox"] });
    const inboxRender = render(
      <App apiClient={client} history={inboxHistory} />,
    );
    const reconcileBtn = await screen.findByRole("button", {
      name: "Reconcile Hold",
    });
    expect(reconcileBtn).toBeDisabled();
    expect(
      screen.queryByRole("button", { name: "Request changes" }),
    ).not.toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Ask a question" }));
    await user.type(
      screen.getByLabelText("What do you want to know?"),
      "Did the worker exit?",
    );
    await user.click(screen.getByRole("button", { name: "Send question" }));
    await waitFor(() => {
      expect(client.resolveInboxCard).toHaveBeenCalledWith(
        "card_hold_ui_1",
        expect.objectContaining({
          action: "ask_question",
          note: "Did the worker exit?",
        }),
      );
    });
    expect(
      vi.mocked(client.resolveInboxCard).mock.calls[0]?.[1]?.terminal_outcome,
    ).toBeUndefined();
    expect(
      await screen.findByText(
        "Follow-up question recorded — card remains pending in your Decision Inbox.",
      ),
    ).toBeInTheDocument();

    // Selecting an explicit terminal outcome enables Reconcile Hold.
    const outcomes = await screen.findByRole("group", {
      name: "Confirmed terminal outcome (required to reconcile hold)",
    });
    expect(
      screen.getByRole("button", { name: "Reconcile Hold" }),
    ).toBeDisabled();
    await user.click(within(outcomes).getByRole("radio", { name: "Failed" }));
    await user.click(screen.getByRole("button", { name: "Reconcile Hold" }));
    await waitFor(() => {
      expect(client.resolveInboxCard).toHaveBeenLastCalledWith(
        "card_hold_ui_1",
        expect.objectContaining({
          action: "accept",
          terminal_outcome: "failed",
        }),
      );
    });
    inboxRender.unmount();

    // 2. Hire Agent modal omits Model/Profile fields and submits cleanly.
    const agentsHistory = createMemoryHistory({ initialEntries: ["/agents"] });
    const agentsRender = render(
      <App apiClient={client} history={agentsHistory} />,
    );
    await user.click(
      await screen.findByRole("button", { name: "Hire Agent" }),
    );
    const hireDialog = await screen.findByRole("dialog", {
      name: "Hire Agent",
    });
    expect(
      within(hireDialog).queryByLabelText("Model (optional)"),
    ).not.toBeInTheDocument();
    expect(
      within(hireDialog).queryByLabelText("Profile (optional)"),
    ).not.toBeInTheDocument();
    await user.type(within(hireDialog).getByLabelText("Name"), "Docs Writer");
    await user.click(
      within(hireDialog).getByRole("button", {
        name: "Hire Agent",
      }),
    );
    await waitFor(() => {
      expect(client.createAgent).toHaveBeenCalled();
    });
    const hirePayload = vi.mocked(client.createAgent).mock.calls[0]?.[0];
    expect(hirePayload?.name).toBe("Docs Writer");
    expect(hirePayload?.model).toBeUndefined();
    expect(hirePayload?.profile).toBeUndefined();
    agentsRender.unmount();

    // 3. Dedicated Routines route shows error banner on listRoutines failure.
    vi.mocked(client.listRoutines).mockRejectedValueOnce(
      new ApiError(500, "internal_error", "Routines temporarily unavailable"),
    );
    const schedulesHistory = createMemoryHistory({
      initialEntries: ["/routines"],
    });
    const schedulesRender = render(
      <App apiClient={client} history={schedulesHistory} />,
    );
    expect(
      await screen.findByText(
        "Unable to load Recurring Schedules from dispatch-server.",
      ),
    ).toBeInTheDocument();
    schedulesRender.unmount();

    // 4. ProductsView & SettingsView preserve saved edits without snapping back to stale props
    //    even if the post-save background refetch fails.
    const projHistory = createMemoryHistory({ initialEntries: ["/products"] });
    const projRender = render(<App apiClient={client} history={projHistory} />);
    await user.click(
      await screen.findByRole("button", { name: "Policy & Safety" }),
    );
    const autoMergeToggle = await screen.findByLabelText(
      "Auto-merge opt-in for acme/dispatch",
    );
    expect(autoMergeToggle).not.toBeChecked();
    await user.click(autoMergeToggle);
    expect(autoMergeToggle).toBeChecked();
    // Make the post-save listProducts refetch fail to prove local state + cache stay updated.
    vi.mocked(client.listProducts).mockRejectedValueOnce(
      new Error("transient refetch failure"),
    );
    await user.click(screen.getByRole("button", { name: "Save Policy" }));
    expect(
      await screen.findByText("Product policy saved."),
    ).toBeInTheDocument();
    expect(
      screen.getByLabelText("Auto-merge opt-in for acme/dispatch"),
    ).toBeChecked();

    // Edits made while a Save Policy PATCH is in flight must not be overwritten on resolution.
    let resolveInFlightPolicy!: (updated: OwnerProductDetail) => void;
    const savedBase = (await client.listProducts()).products[0]!;
    vi.mocked(client.updateProductPolicy).mockImplementationOnce(
      () =>
        new Promise<OwnerProductDetail>((resolve) => {
          resolveInFlightPolicy = resolve;
        }),
    );
    await user.click(screen.getByRole("button", { name: "Save Policy" }));
    await waitFor(() => {
      expect(screen.getByRole("button", { name: "Save Policy" })).toBeDisabled();
    });
    // Uncheck auto-merge while the earlier save (with auto-merge checked) is still in flight.
    await user.click(
      screen.getByLabelText("Auto-merge opt-in for acme/dispatch"),
    );
    expect(
      screen.getByLabelText("Auto-merge opt-in for acme/dispatch"),
    ).not.toBeChecked();
    resolveInFlightPolicy({
      ...savedBase,
      auto_merge_repositories: ["acme/dispatch"],
    });
    expect(
      await screen.findByText(
        "Saved previous policy — unsaved edits remain.",
      ),
    ).toBeInTheDocument();
    expect(
      screen.getByLabelText("Auto-merge opt-in for acme/dispatch"),
    ).not.toBeChecked();
    projRender.unmount();

    const settingsHistory = createMemoryHistory({
      initialEntries: ["/settings"],
    });
    const settingsRender = render(
      <App apiClient={client} history={settingsHistory} />,
    );
    await user.click(
      await screen.findByRole("tab", { name: /Linear Sync/i }),
    );
    const stateIdInput = await screen.findByLabelText(
      "CORE Ready Linear state ID",
    );
    await user.type(stateIdInput, "st_ready_2");
    await user.type(
      screen.getByLabelText("CORE Ready Linear state name"),
      "Ready",
    );
    await user.type(
      screen.getByLabelText("CORE Ready Linear state type"),
      "unstarted",
    );
    vi.mocked(client.getSettings).mockRejectedValueOnce(
      new Error("transient settings refetch failure"),
    );
    await user.click(screen.getByRole("button", { name: "Save Mappings" }));
    expect(
      await screen.findByText(
        "Saved Linear status mappings for Core Platform.",
      ),
    ).toBeInTheDocument();
    expect(
      screen.getByLabelText("CORE Ready Linear state ID"),
    ).toHaveValue("st_ready_2");
    settingsRender.unmount();
  });

  it("enforces product-review UI safeguards: Projects scope sync, Rotate Token race/Escape/TTL, AiDrawer clear/retry, GlobalSearch blur-Escape, and Products Enter", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();
    const { ApiError } = await import("./api/client");

    // 1. ProjectsView: opening + New Project while listProducts is still pending syncs product/repos
    //    once loaded, never sends allowed_actions: [], validates narrowed repos, supports Escape,
    //    creates routines, and surfaces routine toggle errors.
    const defaultProducts = await client.listProducts();
    let resolveProducts!: (val: typeof defaultProducts) => void;
    vi.mocked(client.listProducts).mockImplementationOnce(
      () =>
        new Promise((resolve) => {
          resolveProducts = resolve;
        }),
    );

    const projectsHistory = createMemoryHistory({ initialEntries: ["/projects"] });
    const projectsRender = render(
      <App apiClient={client} history={projectsHistory} />,
    );
    await user.click(
      await screen.findByRole("button", { name: "+ New Project" }),
    );
    const projectDialog = await screen.findByRole("dialog", {
      name: "New Project",
    });

    // Resolve products AFTER modal is already open!
    resolveProducts(defaultProducts);
    await waitFor(() => {
      expect(within(projectDialog).getByLabelText("Product")).toHaveValue(
        "prod_core",
      );
    });

    await user.type(within(projectDialog).getByLabelText("Title"), "Harden Auth");
    // Explicit scope & guardrails must be selected (never defaulted to all)
    await user.click(
      within(projectDialog).getByRole("button", { name: "Create Project" }),
    );
    expect(
      await within(projectDialog).findByText(
        "Select at least one repository for this project.",
      ),
    ).toBeInTheDocument();

    await user.click(within(projectDialog).getByLabelText("acme/dispatch"));
    await user.click(within(projectDialog).getByLabelText("read repo"));
    await user.click(
      within(projectDialog).getByRole("button", { name: "Use Product ceiling" }),
    );
    await user.click(
      within(projectDialog).getByRole("button", { name: "Create Project" }),
    );
    await waitFor(() => {
      expect(client.createProject).toHaveBeenCalledWith(
        expect.objectContaining({
          product_id: "prod_core",
          title: "Harden Auth",
          allowed_repositories: ["acme/dispatch"],
          allowed_actions: ["read_repo"],
          guardrails: expect.objectContaining({
            max_active_secs: 14400,
            max_attempts: 15,
            max_review_rounds: 3,
          }),
        }),
      );
    });

    // Open + New Project again and dismiss with Escape
    await user.click(screen.getByRole("button", { name: "+ New Project" }));
    expect(
      await screen.findByRole("dialog", { name: "New Project" }),
    ).toBeInTheDocument();
    await user.keyboard("{Escape}");
    await waitFor(() => {
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
    });

    // Navigate to Routines, create a routine, and verify routine toggle error banner
    await user.click(screen.getByRole("link", { name: "Routines" }));
    await user.click(
      await screen.findByRole("button", { name: "+ New Routine" }),
    );
    const routineDialog = await screen.findByRole("dialog", {
      name: "New Routine",
    });
    await user.type(
      within(routineDialog).getByLabelText("Routine Name"),
      "Nightly Audit",
    );
    await user.type(
      within(routineDialog).getByLabelText("Prompt Template"),
      "Check open PRs",
    );
    await user.click(
      within(routineDialog).getByRole("button", { name: "Create Routine" }),
    );
    await waitFor(() => {
      expect(client.createRoutine).toHaveBeenCalledWith(
        expect.objectContaining({
          product_id: "prod_core",
          name: "Nightly Audit",
          schedule_cron: "0 9 * * 1-5",
          prompt_template: "Check open PRs",
        }),
      );
    });

    vi.mocked(client.updateRoutine).mockRejectedValueOnce(
      new ApiError(409, "conflict", "Project is completed"),
    );
    const pauseButtons = await screen.findAllByRole("button", {
      name: "Pause",
    });
    await user.click(pauseButtons[0]!);
    expect(await screen.findByText("Project is completed")).toBeInTheDocument();
    projectsRender.unmount();

    // 2. AiDrawer: unconfigured status, API error restores draft without orphan user message,
    //    and Clear discards stale in-flight replies.
    vi.mocked(client.sendAiChat)
      .mockResolvedValueOnce({
        status: "unconfigured",
        reply: "Workspace AI is not configured.",
        grounded_entities: [],
        redaction_applied: false,
      })
      .mockRejectedValueOnce(new ApiError(500, "internal_error", "AI boom"));

    let resolveLateAi!: (val: WorkspaceAiChatResponse) => void;
    vi.mocked(client.sendAiChat).mockImplementationOnce(
      () =>
        new Promise((resolve) => {
          resolveLateAi = resolve;
        }),
    );

    const dashHistory = createMemoryHistory({ initialEntries: ["/dashboard"] });
    const dashRender = render(<App apiClient={client} history={dashHistory} />);
    await user.click(await screen.findByRole("button", { name: /AI/ }));
    const aiInput = await screen.findByLabelText("Ask Workspace AI");
    await user.type(aiInput, "Status check");
    await user.click(screen.getByRole("button", { name: "Send" }));
    expect(
      await screen.findByText("Workspace AI is not configured."),
    ).toBeInTheDocument();

    // Second turn fails -> user message is removed and draft is restored so retrying won't duplicate
    await user.type(aiInput, "Retryable question");
    await user.click(screen.getByRole("button", { name: "Send" }));
    expect(await screen.findByText("AI boom")).toBeInTheDocument();
    expect(aiInput).toHaveValue("Retryable question");

    // Third turn stays in flight -> click Clear -> stale reply must be discarded!
    await user.click(screen.getByRole("button", { name: "Send" }));
    await user.click(screen.getByRole("button", { name: "Clear" }));
    resolveLateAi({
      status: "answered",
      reply: "Stale reply after Clear",
      grounded_entities: [],
      redaction_applied: false,
    });
    await new Promise((r) => setTimeout(r, 20));
    expect(
      screen.queryByText("Stale reply after Clear"),
    ).not.toBeInTheDocument();
    dashRender.unmount();

    // 4. GlobalSearch Tab-blur does not hijack subsequent Escape meant for TicketDetailPane.
    const boardHistory = createMemoryHistory({
      initialEntries: ["/board?ticket=tkt_active_1"],
    });
    const boardRender = render(
      <App apiClient={client} history={boardHistory} />,
    );
    expect(
      await screen.findByRole("complementary", { name: "Ticket detail pane" }),
    ).toBeInTheDocument();
    const searchInput = screen.getByLabelText("Global search");
    await user.click(searchInput);
    // Tab out of search (no search query -> popover not mounted, blur closes open state)
    await user.tab();
    await user.keyboard("{Escape}");
    await waitFor(() => {
      expect(
        screen.queryByRole("complementary", { name: "Ticket detail pane" }),
      ).not.toBeInTheDocument();
    });
    boardRender.unmount();

    // 5. ProductsView: pressing Enter in the new environment input inside Policy & Safety adds the pill.
    const projHistory = createMemoryHistory({ initialEntries: ["/products"] });
    const projRender = render(<App apiClient={client} history={projHistory} />);
    await user.click(
      await screen.findByRole("button", { name: "Policy & Safety" }),
    );
    const envInput = await screen.findByLabelText(
      "New environment name for prod_core",
    );
    await user.type(envInput, "qa{Enter}");
    expect(await screen.findByText(/qa \(staging\)/)).toBeInTheDocument();
    projRender.unmount();
  }, 15_000);

  it("handles council edge cases: tracker URL UUID rejection, exact guardrail ceilings, resume error banner, inherited ticket halts, and storage-unavailable prefs", async () => {
    const user = userEvent.setup();

    // 1. buildTrackerIssueUrl rejects Linear GraphQL UUIDs while accepting 1+ char human keys and https URLs.
    const { buildTrackerIssueUrl } = await import("./lib/format");
    expect(buildTrackerIssueUrl("ENG-142")).toBe(
      "https://linear.app/issue/ENG-142",
    );
    expect(buildTrackerIssueUrl("A-142")).toBe(
      "https://linear.app/issue/A-142",
    );
    expect(buildTrackerIssueUrl("https://linear.app/acme/issue/ENG-142")).toBe(
      "https://linear.app/acme/issue/ENG-142",
    );
    expect(
      buildTrackerIssueUrl("550e8400-e29b-41d4-a716-446655440000"),
    ).toBeNull();

    // 2. ProjectsView: non-half-hour / repeating-decimal product ceiling (2000s) submits exact max_active_secs,
    //    and Resume Project failure surfaces at page level.
    const { client } = createMockClient();
    const baseProducts = await client.listProducts();
    vi.mocked(client.listProducts).mockResolvedValue({
      ...baseProducts,
      products: [
        {
          ...baseProducts.products[0]!,
          project_guardrails: {
            max_active_secs: 2000,
            max_attempts: 4,
            max_review_rounds: 2,
          },
        },
      ],
    });
    const baseProjects = await client.listProjects();
    vi.mocked(client.listProjects).mockResolvedValue({
      ...baseProjects,
      projects: [
        {
          ...baseProjects.projects[0]!,
          stopped: true,
        },
      ],
    });
    vi.mocked(client.resumeProject).mockRejectedValueOnce(
      new ApiError(500, "internal_error", "Resume service unavailable"),
    );

    const projectsHistory = createMemoryHistory({ initialEntries: ["/projects"] });
    const projectsRender = render(
      <App apiClient={client} history={projectsHistory} />,
    );
    await user.click(
      await screen.findByRole("button", { name: "Resume Project" }),
    );
    expect(
      await screen.findByText("Resume service unavailable"),
    ).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "+ New Project" }));
    const projectDialog = await screen.findByRole("dialog");
    await user.type(
      within(projectDialog).getByLabelText("Title"),
      "Exact Ceiling Project",
    );
    await user.click(
      within(projectDialog).getByRole("button", { name: "Select all" }),
    );
    await user.click(
      within(projectDialog).getByRole("button", { name: "Use Product ceiling" }),
    );
    await user.click(
      within(projectDialog).getByRole("button", { name: "Create Project" }),
    );
    await waitFor(() => {
      expect(client.createProject).toHaveBeenCalledWith(
        expect.objectContaining({
          title: "Exact Ceiling Project",
          guardrails: {
            max_active_secs: 2000,
            max_attempts: 4,
            max_review_rounds: 2,
          },
        }),
      );
    });
    projectsRender.unmount();

    // 3. TicketDetailPane: inherited project stop does not render Halt Ticket (prevents stacked stops).
    const detailClient = createMockClient().client;
    const baseDetail = await detailClient.getTicketDetail("tkt_active_1");
    vi.mocked(detailClient.getTicketDetail).mockResolvedValueOnce({
      ...baseDetail,
      ticket: {
        ...baseDetail.ticket,
        stopped: true,
      },
      stop_controls: [
        {
          scope: "project",
          target_id: "proj_q2",
          reason: "Project halted for audit",
        },
      ],
    });
    const boardHistory = createMemoryHistory({
      initialEntries: ["/board?ticket=tkt_active_1"],
    });
    const boardRender = render(
      <App apiClient={detailClient} history={boardHistory} />,
    );
    const pane = await screen.findByRole("complementary", {
      name: "Ticket detail pane",
    });
    expect(
      await within(pane).findByText("Halted by project"),
    ).toBeInTheDocument();
    expect(
      within(pane).queryByRole("button", { name: "Halt Ticket" }),
    ).not.toBeInTheDocument();
    boardRender.unmount();

    // 3b. TicketDetailPane: direct stop without onResumeTicket surfaces directTicketStop.reason on the fallback pill.
    const directStopClient = createMockClient().client;
    const directStopDetail = await directStopClient.getTicketDetail("tkt_active_1");
    vi.mocked(directStopClient.getTicketDetail).mockResolvedValueOnce({
      ...directStopDetail,
      ticket: {
        ...directStopDetail.ticket,
        stopped: true,
      },
      stop_controls: [
        {
          scope: "ticket",
          target_id: "tkt_active_1",
          reason: "Waiting on manual database check",
        },
      ],
    });
    const standaloneQueryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    });
    const standaloneRender = render(
      <QueryClientProvider client={standaloneQueryClient}>
        <WorkspaceApiProvider client={directStopClient}>
          <TicketDetailPane
            ticketId="tkt_active_1"
            agents={[]}
            onClose={() => {}}
            onSelectTicket={() => {}}
            onRequestStageChange={() => {}}
            onRequestStop={() => {}}
          />
        </WorkspaceApiProvider>
      </QueryClientProvider>,
    );
    const directPill = await screen.findByText("Ticket halted");
    expect(directPill).toHaveAttribute(
      "title",
      "Waiting on manual database check",
    );
    standaloneRender.unmount();

    // 4. writeWorkspacePreferences retains updates in memory even when stale persisted data exists and setItem throws.
    const { writeWorkspacePreferences, readWorkspacePreferences } =
      await import("./lib/preferences");
    writeWorkspacePreferences({ theme: "dark", showBacklogByDefault: false });
    const setItemSpy = vi
      .spyOn(Storage.prototype, "setItem")
      .mockImplementation(() => {
        throw new Error("QuotaExceededError");
      });
    try {
      const updated = writeWorkspacePreferences({ theme: "light" });
      expect(updated.theme).toBe("light");
      expect(readWorkspacePreferences().theme).toBe("light");
      const merged = writeWorkspacePreferences({ showBacklogByDefault: true });
      expect(merged.theme).toBe("light");
      expect(merged.showBacklogByDefault).toBe(true);
      expect(readWorkspacePreferences().theme).toBe("light");
      expect(readWorkspacePreferences().showBacklogByDefault).toBe(true);
    } finally {
      setItemSpy.mockRestore();
      writeWorkspacePreferences({ theme: "dark", showBacklogByDefault: false });
    }
  });

  it("enforces productId/projectId wire parity across GlobalSearch, Board saved views, and legacy route redirects", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();

    vi.mocked(client.searchWorkspace).mockResolvedValue({
      org_id: "org_demo",
      query: "core",
      tickets: [],
      projects: [
        {
          id: "proj_1",
          product_id: "prod_core",
          title: "Ship Kanban Workspace",
          status: "active",
        },
      ],
      products: [
        {
          product_id: "prod_core",
          name: "Dispatch Core",
          slug: "dispatch-core",
          status: "active",
          allowed_repositories: ["acme/dispatch"],
        },
      ],
      agents: [],
    });

    // 1. GlobalSearch clicking a Product result navigates to /board?productId=... and passes product_id on the wire.
    const searchHistory = createMemoryHistory({
      initialEntries: ["/dashboard"],
    });
    const searchRender = render(
      <App apiClient={client} history={searchHistory} />,
    );
    const searchInput = await screen.findByLabelText("Global search");
    await user.type(searchInput, "core");

    const resultsRegion = await screen.findByRole("region", {
      name: "Search results",
    });
    await user.click(
      await within(resultsRegion).findByRole("button", {
        name: /Core\s+1 repos/i,
      }),
    );
    await waitFor(() => {
      expect(searchHistory.location.pathname).toBe("/board");
      expect(searchHistory.location.search).toContain("productId=prod_core");
      expect(searchHistory.location.search).not.toContain("projectId=");
      expect(client.listTickets).toHaveBeenLastCalledWith(
        expect.objectContaining({
          product_id: "prod_core",
          project_id: undefined,
        }),
        expect.anything(),
      );
    });

    // 2. GlobalSearch clicking a Project result navigates to /board?projectId=... and passes project_id on the wire.
    await user.clear(searchInput);
    await user.type(searchInput, "ship");
    const resultsRegion2 = await screen.findByRole("region", {
      name: "Search results",
    });
    await user.click(
      await within(resultsRegion2).findByRole("button", {
        name: /Ship Kanban Workspace/i,
      }),
    );
    await waitFor(() => {
      expect(searchHistory.location.pathname).toBe("/board");
      expect(searchHistory.location.search).toContain("projectId=proj_1");
      expect(searchHistory.location.search).not.toContain("productId=");
      expect(client.listTickets).toHaveBeenLastCalledWith(
        expect.objectContaining({
          product_id: undefined,
          project_id: "proj_1",
        }),
        expect.anything(),
      );
    });
    searchRender.unmount();

    // 3. /board?productId=...&projectId=... hydrates both filters and roundtrips cleanly through Saved Views.
    const boardHistory = createMemoryHistory({
      initialEntries: ["/board?productId=prod_core&projectId=proj_1"],
    });
    const boardRender = render(
      <App apiClient={client} history={boardHistory} />,
    );
    await waitFor(() => {
      expect(screen.getByLabelText("Filter by product")).toHaveValue(
        "prod_core",
      );
      expect(screen.getByLabelText("Filter by project")).toHaveValue("proj_1");
      expect(client.listTickets).toHaveBeenLastCalledWith(
        expect.objectContaining({
          product_id: "prod_core",
          project_id: "proj_1",
        }),
        expect.anything(),
      );
    });

    await user.click(screen.getByRole("button", { name: "+ Save View" }));
    const viewNameInput = await screen.findByLabelText("Saved view name");
    await user.type(viewNameInput, "Core Project Scope");
    await user.click(screen.getByRole("button", { name: "Save" }));
    await waitFor(() => {
      expect(client.createSavedView).toHaveBeenCalledWith(
        expect.objectContaining({
          name: "Core Project Scope",
          filters: expect.objectContaining({
            product_id: "prod_core",
            project_id: "proj_1",
          }),
        }),
      );
    });

    // Clear filters, then click the saved view to confirm both productId and projectId restore cleanly.
    await user.click(screen.getByRole("button", { name: "Clear Filters" }));
    await waitFor(() => {
      expect(screen.getByLabelText("Filter by product")).toHaveValue("");
      expect(screen.getByLabelText("Filter by project")).toHaveValue("");
    });
    await user.click(
      await screen.findByRole("button", { name: "Core Project Scope" }),
    );
    await waitFor(() => {
      expect(boardHistory.location.search).toContain("productId=prod_core");
      expect(boardHistory.location.search).toContain("projectId=proj_1");
      expect(screen.getByLabelText("Filter by product")).toHaveValue(
        "prod_core",
      );
      expect(screen.getByLabelText("Filter by project")).toHaveValue("proj_1");
    });
    boardRender.unmount();

    // 4. Legacy route redirects (/goals -> /projects and /schedules -> /routines) stay intact.
    const goalsRedirectHistory = createMemoryHistory({
      initialEntries: ["/goals"],
    });
    const goalsRedirectRender = render(
      <App apiClient={client} history={goalsRedirectHistory} />,
    );
    expect(
      await screen.findByRole("heading", { name: "Projects" }),
    ).toBeInTheDocument();
    expect(goalsRedirectHistory.location.pathname).toBe("/projects");
    goalsRedirectRender.unmount();

    const schedulesRedirectHistory = createMemoryHistory({
      initialEntries: ["/schedules"],
    });
    const schedulesRedirectRender = render(
      <App apiClient={client} history={schedulesRedirectHistory} />,
    );
    expect(
      await screen.findByRole("heading", { name: "Routines" }),
    ).toBeInTheDocument();
    expect(schedulesRedirectHistory.location.pathname).toBe("/routines");
    schedulesRedirectRender.unmount();

    // 5. Legacy /board bookmarks carrying goalId map projectId -> productId and goalId -> projectId.
    const legacyBothHistory = createMemoryHistory({
      initialEntries: ["/board?projectId=prod_core&goalId=proj_1"],
    });
    const legacyBothRender = render(
      <App apiClient={client} history={legacyBothHistory} />,
    );
    await waitFor(() => {
      expect(screen.getByLabelText("Filter by product")).toHaveValue(
        "prod_core",
      );
      expect(screen.getByLabelText("Filter by project")).toHaveValue("proj_1");
      expect(client.listTickets).toHaveBeenLastCalledWith(
        expect.objectContaining({
          product_id: "prod_core",
          project_id: "proj_1",
        }),
        expect.anything(),
      );
    });
    legacyBothRender.unmount();

    const legacyGoalOnlyHistory = createMemoryHistory({
      initialEntries: ["/board?goalId=proj_1"],
    });
    const legacyGoalOnlyRender = render(
      <App apiClient={client} history={legacyGoalOnlyHistory} />,
    );
    await waitFor(() => {
      expect(screen.getByLabelText("Filter by product")).toHaveValue("");
      expect(screen.getByLabelText("Filter by project")).toHaveValue("proj_1");
      expect(client.listTickets).toHaveBeenLastCalledWith(
        expect.objectContaining({
          product_id: undefined,
          project_id: "proj_1",
        }),
        expect.anything(),
      );
    });
    legacyGoalOnlyRender.unmount();
  });

  it("supports creating and editing first-class Products, surfaces archive 409 conflicts, and renders friendly Product names across views", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();

    // 1. ProductsView: create a Product via + New Product modal with auto-derived editable slug and collapsible initial repos/envs.
    const prodHistory = createMemoryHistory({ initialEntries: ["/products"] });
    const prodRender = render(<App apiClient={client} history={prodHistory} />);

    expect(
      await screen.findByRole("heading", { name: "Dispatch Core" }),
    ).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "+ New Product" }));
    const createDialog = await screen.findByRole("dialog", {
      name: "New Product",
    });

    const nameInput = within(createDialog).getByLabelText("Name");
    const slugInput = within(createDialog).getByLabelText("Slug");
    await user.type(nameInput, "Billing Portal");
    expect(slugInput).toHaveValue("billing-portal");

    await user.clear(slugInput);
    await user.type(slugInput, "billing-web");
    // Typing into Name after manually editing Slug keeps the manual slug frozen.
    await user.type(nameInput, " v2");
    expect(slugInput).toHaveValue("billing-web");
    await user.clear(nameInput);
    await user.type(nameInput, "Billing Portal");
    expect(slugInput).toHaveValue("billing-web");

    await user.type(
      within(createDialog).getByLabelText("Description"),
      "Customer invoicing and subscriptions",
    );
    await user.click(
      within(createDialog).getByText(
        "Initial Repositories & Environments (optional)",
      ),
    );
    await user.type(
      within(createDialog).getByLabelText("Allowed Repositories"),
      "acme/billing{Enter}",
    );
    await user.type(
      within(createDialog).getByLabelText("Allowed Environments"),
      "preview{Enter}",
    );
    await user.click(
      within(createDialog).getByRole("button", { name: "Create Product" }),
    );

    await waitFor(() => {
      expect(client.createProduct).toHaveBeenCalledWith(
        expect.objectContaining({
          name: "Billing Portal",
          slug: "billing-web",
          description: "Customer invoicing and subscriptions",
          allowed_repositories: ["acme/billing"],
          allowed_environments: [{ name: "preview", tier: "staging" }],
        }),
      );
    });
    expect(
      await screen.findByRole("heading", { name: "Billing Portal" }),
    ).toBeInTheDocument();

    // 2. Edit Product identity and verify 409 Conflict archive error is surfaced cleanly.
    const coreCard = screen.getByRole("article", {
      name: "Product Dispatch Core",
    });
    await user.click(
      within(coreCard).getByRole("button", { name: "Edit Product" }),
    );
    const editDialog = await screen.findByRole("dialog", {
      name: "Edit Product",
    });

    vi.mocked(client.updateProduct).mockRejectedValueOnce(
      new ApiError(
        409,
        "conflict",
        "cannot archive product while projects or tickets have active or held executions",
      ),
    );
    await user.selectOptions(
      within(editDialog).getByLabelText("Status"),
      "archived",
    );
    await user.click(
      within(editDialog).getByRole("button", { name: "Save Product" }),
    );
    expect(
      await within(editDialog).findByText(
        "cannot archive product while projects or tickets have active or held executions",
      ),
    ).toBeInTheDocument();

    // Switching back to paused and renaming succeeds cleanly.
    const editNameInput = within(editDialog).getByLabelText("Name");
    await user.clear(editNameInput);
    await user.type(editNameInput, "Dispatch Platform");
    await user.selectOptions(
      within(editDialog).getByLabelText("Status"),
      "paused",
    );
    await user.click(
      within(editDialog).getByRole("button", { name: "Save Product" }),
    );
    await waitFor(() => {
      expect(client.updateProduct).toHaveBeenLastCalledWith("prod_core", {
        name: "Dispatch Platform",
        description: "Multi-agent orchestration control plane",
        status: "paused",
      });
    });
    expect(
      await screen.findByRole("heading", { name: "Dispatch Platform" }),
    ).toBeInTheDocument();
    prodRender.unmount();

    // 3. Friendly Product names render across Dashboard, Board, Projects, Schedules, Inbox, QuickAdd, Search, and TicketDetailPane.
    const { client: freshClient } = createMockClient();

    // Dashboard
    const dashRender = render(
      <App
        apiClient={freshClient}
        history={createMemoryHistory({ initialEntries: ["/dashboard"] })}
      />,
    );
    expect(
      (await screen.findAllByText(/Dispatch Core/)).length,
    ).toBeGreaterThan(0);
    dashRender.unmount();

    // Board (filter dropdown, Kanban cards, list view, Quick Add, Global Search, Ticket Detail Pane)
    const boardRender = render(
      <App
        apiClient={freshClient}
        history={createMemoryHistory({ initialEntries: ["/board"] })}
      />,
    );
    expect(
      await screen.findByRole("option", { name: "Dispatch Core" }),
    ).toBeInTheDocument();
    expect(
      screen.getAllByText(/Dispatch Core · Ship Kanban Workspace/).length,
    ).toBeGreaterThan(0);

    // QuickAdd modal product dropdown
    await user.click(screen.getByRole("button", { name: "+ Quick Add" }));
    const qaDialog = await screen.findByRole("dialog", { name: "Quick Add Ticket" });
    expect(
      within(qaDialog).getByRole("option", { name: "Dispatch Core" }),
    ).toBeInTheDocument();
    await user.click(within(qaDialog).getByRole("button", { name: "Close" }));

    // GlobalSearch shows friendly product name
    const searchInput = screen.getByLabelText("Global search");
    await user.type(searchInput, "Dispatch");
    const resultsRegion = await screen.findByRole("region", {
      name: "Search results",
    });
    expect(
      await within(resultsRegion).findByRole("button", {
        name: /Dispatch Core/i,
      }),
    ).toBeInTheDocument();
    await user.clear(searchInput);

    // TicketDetailPane breadcrumb & property row show friendly product name
    await user.click(
      screen.getByRole("button", { name: "Build owner workspace API" }),
    );
    const detailPane = await screen.findByRole("complementary", {
      name: "Ticket detail pane",
    });
    expect(
      within(detailPane).getAllByText("Dispatch Core").length,
    ).toBeGreaterThanOrEqual(2);
    boardRender.unmount();

    // Projects, Schedules, and Inbox views show friendly product name
    for (const route of ["/projects", "/routines", "/inbox"]) {
      const viewRender = render(
        <App
          apiClient={freshClient}
          history={createMemoryHistory({ initialEntries: [route] })}
        />,
      );
      expect(
        (await screen.findAllByText("Dispatch Core")).length,
      ).toBeGreaterThan(0);
      viewRender.unmount();
    }
  });

  it("enforces archived-product UI guards, modal Escape dismissal, and cross-product mutation isolation", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();

    // Seed two products: one archived ("Legacy Core"), one active ("Billing Portal").
    const archivedProduct: OwnerProductDetail = {
      product_id: "prod_archived",
      org_id: "org_demo",
      name: "Legacy Core",
      slug: "legacy-core",
      description: "Decommissioned platform",
      status: "archived",
      created_at: "2026-04-01T12:00:00Z",
      updated_at: "2026-04-01T12:00:00Z",
      allowed_repositories: ["acme/legacy"],
      auto_merge_repositories: [],
      allowed_environments: [{ name: "staging", tier: "staging" }],
      allowed_actions: ["read_repo"],
      execution_guardrails: {
        stall_timeout_secs: 600,
        soft_checkpoint_secs: 2700,
        hard_ceiling_secs: 5400,
      },
      project_guardrails: {
        max_active_secs: 14400,
        max_attempts: 15,
        max_review_rounds: 3,
      },
      project_count: 1,
      active_project_count: 0,
      ticket_count: 2,
      in_progress_tickets: 0,
      blocked_tickets: 0,
      done_tickets: 2,
      routine_count: 0,
    };
    const activeProduct: OwnerProductDetail = {
      ...archivedProduct,
      product_id: "prod_billing",
      name: "Billing Portal",
      slug: "billing-portal",
      description: "Active billing product",
      status: "active",
    };

    const baseDashboard = await client.getDashboard();
    let mockProductsList: OwnerProductDetail[] = [
      archivedProduct,
      activeProduct,
    ];
    vi.mocked(client.listProducts).mockImplementation(async () => ({
      org_id: "org_demo",
      products: mockProductsList,
    }));
    vi.mocked(client.getDashboard).mockImplementation(async () => ({
      ...baseDashboard,
      products: mockProductsList,
    }));

    // 1. ProductsView: archived Policy & Safety drawer shows read-only banner and disabled controls.
    const prodRender = render(
      <App
        apiClient={client}
        history={createMemoryHistory({ initialEntries: ["/products"] })}
      />,
    );
    const archivedCard = await screen.findByRole("article", {
      name: "Product Legacy Core",
    });
    await user.click(
      within(archivedCard).getByRole("button", { name: "Policy & Safety" }),
    );
    const policyDrawer = await screen.findByRole("dialog", {
      name: "Legacy Core",
    });
    expect(
      within(policyDrawer).getByText(/This product is archived/i),
    ).toBeInTheDocument();
    expect(
      within(policyDrawer).getByRole("button", { name: "Save Policy" }),
    ).toBeDisabled();
    expect(
      within(policyDrawer).getByLabelText("Add repository to prod_archived"),
    ).toBeDisabled();
    expect(
      within(policyDrawer).getByRole("checkbox", { name: "read repo" }),
    ).toBeDisabled();
    await user.keyboard("{Escape}");
    await waitFor(() => {
      expect(
        screen.queryByRole("dialog", { name: "Legacy Core" }),
      ).not.toBeInTheDocument();
    });

    // 2. + New Product modal dismisses on Escape.
    await user.click(screen.getByRole("button", { name: "+ New Product" }));
    expect(
      await screen.findByRole("dialog", { name: "New Product" }),
    ).toBeInTheDocument();
    await user.keyboard("{Escape}");
    await waitFor(() => {
      expect(
        screen.queryByRole("dialog", { name: "New Product" }),
      ).not.toBeInTheDocument();
    });

    // 3. Cross-product mutation isolation on Edit Product: an in-flight failure from Product A
    //    must not close or inject an error into Product B's modal.
    let rejectProductA!: (err: Error) => void;
    const productAPromise = new Promise<OwnerProductDetail>((_res, rej) => {
      rejectProductA = rej;
    });
    vi.mocked(client.updateProduct).mockReturnValueOnce(productAPromise);

    await user.click(
      within(archivedCard).getByRole("button", { name: "Edit Product" }),
    );
    const editA = await screen.findByRole("dialog", { name: "Edit Product" });
    await user.click(
      within(editA).getByRole("button", { name: "Save Product" }),
    );
    // Dismiss Product A via Escape while the request is still in-flight, then open Product B.
    await user.keyboard("{Escape}");
    await waitFor(() => {
      expect(
        screen.queryByRole("dialog", { name: "Edit Product" }),
      ).not.toBeInTheDocument();
    });

    const billingCard = screen.getByRole("article", {
      name: "Product Billing Portal",
    });
    await user.click(
      within(billingCard).getByRole("button", { name: "Edit Product" }),
    );
    const editB = await screen.findByRole("dialog", { name: "Edit Product" });
    expect(within(editB).getByLabelText("Name")).toHaveValue("Billing Portal");

    // Reject Product A's stale request: Product B's modal must remain open with no alert from A.
    rejectProductA(
      new ApiError(409, "conflict", "stale failure from Legacy Core"),
    );
    await new Promise((resolve) => setTimeout(resolve, 25));
    expect(
      screen.getByRole("dialog", { name: "Edit Product" }),
    ).toBeInTheDocument();
    expect(
      within(editB).queryByText("stale failure from Legacy Core"),
    ).not.toBeInTheDocument();
    expect(within(editB).getByLabelText("Name")).toHaveValue("Billing Portal");
    prodRender.unmount();

    // 4. Archived product excluded/blocked in QuickAddModal, SchedulesView, and ProjectsView.
    //    First test mixed (1 archived first, 1 active second with 0 projects) -> active product is
    //    auto-selected AND typing a manual project ID into #qa-project is preserved across keystrokes.
    const mixedBoardRender = render(
      <App
        apiClient={client}
        history={createMemoryHistory({ initialEntries: ["/board"] })}
      />,
    );
    await user.click(await screen.findByRole("button", { name: "+ Quick Add" }));
    const qaMixed = await screen.findByRole("dialog", {
      name: "Quick Add Ticket",
    });
    expect(within(qaMixed).getByLabelText("Product")).toHaveValue(
      "prod_billing",
    );
    const manualProjectInput = within(qaMixed).getByLabelText("Project");
    expect(manualProjectInput).not.toBeDisabled();
    // Typing a project ID whose prefix matches another product's project (`proj_1`) must not wipe mid-typing.
    await user.type(manualProjectInput, "proj_1_manual");
    expect(manualProjectInput).toHaveValue("proj_1_manual");
    mixedBoardRender.unmount();

    //    Now test all-archived workspace -> submit & #qa-project disabled + inline notice across all 3 modals.
    mockProductsList = [archivedProduct];

    // QuickAddModal
    const qaAllArchivedRender = render(
      <App
        apiClient={client}
        history={createMemoryHistory({ initialEntries: ["/board"] })}
      />,
    );
    await user.click(await screen.findByRole("button", { name: "+ Quick Add" }));
    const qaArchived = await screen.findByRole("dialog", {
      name: "Quick Add Ticket",
    });
    expect(
      await within(qaArchived).findByText(/All products are archived/i),
    ).toBeInTheDocument();
    expect(within(qaArchived).getByLabelText("Project")).toBeDisabled();
    expect(
      within(qaArchived).getByRole("button", { name: "Create Ticket" }),
    ).toBeDisabled();
    qaAllArchivedRender.unmount();

    // SchedulesView (+ New Routine)
    const schedRender = render(
      <App
        apiClient={client}
        history={createMemoryHistory({ initialEntries: ["/routines"] })}
      />,
    );
    await user.click(
      await screen.findByRole("button", { name: "+ New Routine" }),
    );
    const routineModal = await screen.findByRole("dialog", {
      name: "New Routine",
    });
    expect(
      await within(routineModal).findByText(/All products are archived/i),
    ).toBeInTheDocument();
    expect(
      within(routineModal).getByRole("button", { name: "Create Routine" }),
    ).toBeDisabled();
    schedRender.unmount();

    // ProjectsView (+ New Project)
    const projectsRender = render(
      <App
        apiClient={client}
        history={createMemoryHistory({ initialEntries: ["/projects"] })}
      />,
    );
    await user.click(
      await screen.findByRole("button", { name: "+ New Project" }),
    );
    const projectModal = await screen.findByRole("dialog", {
      name: "New Project",
    });
    expect(
      await within(projectModal).findByText(/All products are archived/i),
    ).toBeInTheDocument();
    expect(
      within(projectModal).getByRole("button", { name: "Create Project" }),
    ).toBeDisabled();
    projectsRender.unmount();
  });
});

describe("Interactive Agent Chat Sessions (/agents and /products)", () => {
  it("opens direct agent chat from /agents, creates a session, sends multi-turn messages, renames, pins, and archives", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();

    render(
      <App
        apiClient={client}
        history={createMemoryHistory({ initialEntries: ["/agents"] })}
      />,
    );

    const agentCard = await screen.findByRole("article", {
      name: "Agent Codex Builder",
    });
    await user.click(within(agentCard).getByRole("button", { name: "Chat" }));

    const drawer = await screen.findByRole("dialog", {
      name: "Chat with Codex Builder",
    });
    const initialTranscript = await within(drawer).findByRole("log");
    expect(
      await within(initialTranscript).findByText("All core checks are green."),
    ).toBeInTheDocument();

    // Create a brand new chat session from inside the drawer.
    await user.click(
      within(drawer).getByRole("button", { name: "+ New Chat" }),
    );
    await user.type(
      within(drawer).getByLabelText("Title (optional)"),
      "Incident Triage",
    );
    await user.click(
      within(drawer).getByRole("button", { name: "Start Chat" }),
    );

    expect(
      await within(drawer).findByRole("heading", { name: "Incident Triage" }),
    ).toBeInTheDocument();

    // Send multi-turn messages via composer (Enter sends).
    const transcript = within(drawer).getByRole("log");
    const composer = within(drawer).getByLabelText("Message Codex Builder");
    await user.type(composer, "Summarize open blockers{Enter}");
    expect(
      await within(transcript).findByText(
        'Reply from Codex Builder: "Summarize open blockers"',
      ),
    ).toBeInTheDocument();

    await user.type(composer, "Draft next steps");
    await user.click(within(drawer).getByRole("button", { name: "Send" }));
    expect(
      await within(transcript).findByText(
        'Reply from Codex Builder: "Draft next steps"',
      ),
    ).toBeInTheDocument();

    // Inline rename + pin + archive + restore via Archived toggle.
    await user.click(within(drawer).getByRole("button", { name: "Rename" }));
    const renameInput = within(drawer).getByLabelText("Rename chat session");
    await user.clear(renameInput);
    await user.type(renameInput, "Blocker Triage Plan");
    await user.click(within(drawer).getByRole("button", { name: "Save" }));
    expect(
      await within(drawer).findByRole("heading", {
        name: "Blocker Triage Plan",
      }),
    ).toBeInTheDocument();

    await user.click(within(drawer).getByRole("button", { name: "Pin" }));
    expect(
      await within(drawer).findByRole("button", { name: "Unpin" }),
    ).toBeInTheDocument();

    await user.click(within(drawer).getByRole("button", { name: "Archive" }));
    await user.click(within(drawer).getByLabelText("Archived"));
    const archivedItem = await within(drawer).findByRole("button", {
      name: /Blocker Triage Plan/,
    });
    await user.click(archivedItem);
    expect(
      await within(drawer).findByText(/This chat session is archived/i),
    ).toBeInTheDocument();
    expect(
      within(drawer).getByLabelText("Message Codex Builder"),
    ).toBeDisabled();

    // Restore re-enables the composer.
    await user.click(within(drawer).getByRole("button", { name: "Restore" }));
    await waitFor(() => {
      expect(
        within(drawer).getByLabelText("Message Codex Builder"),
      ).not.toBeDisabled();
    });

    // Escape closes the drawer cleanly.
    await user.keyboard("{Escape}");
    await waitFor(() => {
      expect(
        screen.queryByRole("dialog", { name: "Chat with Codex Builder" }),
      ).not.toBeInTheDocument();
    });
  });

  it("opens Product-scoped pinned chats from /products with count badge and honest unavailable state", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();

    // Override createChatTurn to simulate an unconfigured/unavailable harness reply while preserving owner message.
    const originalGetSession = client.getChatSession;
    const unavailMessages = new Map<string, AgentChatMessageItem[]>();
    client.createChatTurn = vi.fn(async (sessionId, body) => {
      const detail = await originalGetSession(sessionId);
      const seq = detail.messages.length + 1;
      const ownerMsg: AgentChatMessageItem = {
        id: `cmsg_unavail_${seq}`,
        session_id: sessionId,
        seq,
        role: "owner",
        content: body.content,
        status: "completed",
        created_at: "2026-12-13T18:00:00Z",
      };
      const agentMsg: AgentChatMessageItem = {
        id: `cmsg_unavail_${seq + 1}`,
        session_id: sessionId,
        seq: seq + 1,
        role: "agent",
        content:
          "Interactive agent chat is not configured on this server. Your message was saved.",
        status: "unavailable",
        created_at: "2026-12-13T18:00:00Z",
      };
      unavailMessages.set(sessionId, [...detail.messages, ownerMsg, agentMsg]);
      return {
        session: {
          ...detail.session,
          message_count: detail.messages.length + 2,
          last_message_preview: agentMsg.content,
        },
        turn: {
          id: `turn_unavail_${seq}`,
          session_id: sessionId,
          turn_seq: 1,
          mode: "send" as const,
          status: "unavailable" as const,
          owner_message_id: ownerMsg.id,
          agent_message_id: agentMsg.id,
          created_at: "2026-12-13T18:00:00Z",
        },
        owner_message: ownerMsg,
      };
    });
    client.getChatSession = vi.fn(async (sessionId, orgIdArg, signal) => {
      const base = await originalGetSession(sessionId, orgIdArg, signal);
      const override = unavailMessages.get(sessionId);
      return override ? { ...base, messages: override } : base;
    });

    render(
      <App
        apiClient={client}
        history={createMemoryHistory({ initialEntries: ["/products"] })}
      />,
    );

    const productCard = await screen.findByRole("article", {
      name: "Product Dispatch Core",
    });
    // Pre-seeded active product chat displays count badge = 1.
    expect(
      await within(productCard).findByLabelText("1 active chat"),
    ).toBeInTheDocument();

    await user.click(
      within(productCard).getByRole("button", { name: /Chats/i }),
    );

    const drawer = await screen.findByRole("dialog", {
      name: "Dispatch Core Chats",
    });
    const initialTranscript = await within(drawer).findByRole("log");
    expect(
      await within(initialTranscript).findByText("All core checks are green."),
    ).toBeInTheDocument();

    // Creating a new Product chat defaults `pinned` to true and passes `scope_kind: "product"`.
    await user.click(
      within(drawer).getByRole("button", { name: "+ New Chat" }),
    );
    const pinCheckbox = within(drawer).getByRole("checkbox", {
      name: /Pin this chat/i,
    });
    expect(pinCheckbox).toBeChecked();
    await user.click(
      within(drawer).getByRole("button", { name: "Start Chat" }),
    );

    expect(client.createChatSession).toHaveBeenCalledWith(
      expect.objectContaining({
        scope_kind: "product",
        product_id: "prod_core",
        pinned: true,
      }),
    );

    // Send a message and verify owner message + honest Unavailable status badge render.
    const composer = await within(drawer).findByLabelText(
      "Message Codex Builder",
    );
    await user.type(composer, "Review product roadmap{Enter}");

    const activeTranscript = await within(drawer).findByRole("log");
    expect(
      await within(activeTranscript).findByText("Review product roadmap"),
    ).toBeInTheDocument();
    expect(
      await within(activeTranscript).findByText("Unavailable"),
    ).toBeInTheDocument();
    expect(
      await within(activeTranscript).findByText(/not configured on this server/i),
    ).toBeInTheDocument();
  });

  it("disables composer and non-archive actions on archived Product chats while keeping transcript readable and defensive archive enabled", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();

    // Mark Dispatch Core as archived.
    await client.updateProduct("prod_core", { status: "archived" });

    render(
      <App
        apiClient={client}
        history={createMemoryHistory({ initialEntries: ["/products"] })}
      />,
    );

    const productCard = await screen.findByRole("article", {
      name: "Product Dispatch Core",
    });
    await user.click(
      within(productCard).getByRole("button", { name: /Chats/i }),
    );

    const drawer = await screen.findByRole("dialog", {
      name: "Dispatch Core Chats",
    });

    // Existing transcript remains readable.
    const archivedTranscript = await within(drawer).findByRole("log");
    expect(
      await within(archivedTranscript).findByText("All core checks are green."),
    ).toBeInTheDocument();

    // Archived-product banner shown; + New Chat, Rename, Unpin, and composer are disabled.
    expect(
      within(drawer).getByText(/This product is archived/i),
    ).toBeInTheDocument();
    expect(
      within(drawer).getByRole("button", { name: "+ New Chat" }),
    ).toBeDisabled();
    expect(
      within(drawer).getByRole("button", { name: "Rename" }),
    ).toBeDisabled();
    expect(
      within(drawer).getByRole("button", { name: "Unpin" }),
    ).toBeDisabled();
    expect(
      within(drawer).getByLabelText("Message Codex Builder"),
    ).toBeDisabled();

    // Defensive Archive remains enabled on an active session under an archived product!
    const archiveBtn = within(drawer).getByRole("button", { name: "Archive" });
    expect(archiveBtn).not.toBeDisabled();
    await user.click(archiveBtn);
    expect(client.updateChatSession).toHaveBeenCalledWith(
      "chat_prod_core_1",
      expect.objectContaining({ status: "archived" }),
      expect.anything(),
    );
  });

  it("keeps newly created session active across delayed list refetches and isolates drafts/pending state across session switches", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();

    // Delay listChatSessions refetch after createChatSession to prove synchronous cache insert prevents bouncing.
    const originalList = client.listChatSessions;
    let delayList = false;
    const delayedListGate: { resolve: (() => void) | null } = { resolve: null };
    client.listChatSessions = vi.fn(async (params, signal) => {
      if (delayList) {
        await new Promise<void>((resolve) => {
          delayedListGate.resolve = resolve;
        });
      }
      return originalList(params, signal);
    });

    // Make createChatTurn controllable so we can switch sessions mid-flight.
    const originalCreateTurn = client.createChatTurn;
    const slowPostGate: { resolve: (() => void) | null } = { resolve: null };
    client.createChatTurn = vi.fn(async (sessionId, body, opts) => {
      await new Promise<void>((resolve) => {
        slowPostGate.resolve = resolve;
      });
      return originalCreateTurn(sessionId, body, opts);
    });

    render(
      <App
        apiClient={client}
        history={createMemoryHistory({ initialEntries: ["/agents"] })}
      />,
    );

    const agentCard = await screen.findByRole("article", {
      name: "Agent Codex Builder",
    });
    await user.click(within(agentCard).getByRole("button", { name: "Chat" }));

    const drawer = await screen.findByRole("dialog", {
      name: "Chat with Codex Builder",
    });
    await within(drawer).findByText("How is Dispatch Core looking?");

    // Create a second session while list refetch is stalled.
    delayList = true;
    await user.click(
      within(drawer).getByRole("button", { name: "+ New Chat" }),
    );
    await user.type(
      within(drawer).getByLabelText("Title (optional)"),
      "Slow Network Session",
    );
    await user.click(
      within(drawer).getByRole("button", { name: "Start Chat" }),
    );

    // Must immediately show and stay on "Slow Network Session" even before refetch settles!
    expect(
      await within(drawer).findByRole("heading", {
        name: "Slow Network Session",
      }),
    ).toBeInTheDocument();
    delayList = false;
    delayedListGate.resolve?.();

    // Start sending a message in "Slow Network Session", then immediately switch back to the first session.
    const composer = within(drawer).getByLabelText("Message Codex Builder");
    await user.type(composer, "Pending message{Enter}");
    expect(
      await within(drawer).findByText(/Waiting for Codex Builder to reply/i),
    ).toBeInTheDocument();
    // Archive button is disabled while a turn is in flight on the active session.
    expect(
      within(drawer).getByRole("button", { name: "Archive" }),
    ).toBeDisabled();

    // Switch to the first session while Slow Network Session's send is still in flight.
    await user.click(
      within(drawer).getByRole("button", {
        name: /Dispatch Core · Codex Builder/,
      }),
    );

    // Pending banner and draft must NOT leak into the other session, and its composer stays enabled!
    expect(
      within(drawer).queryByText(/Waiting for Codex Builder to reply/i),
    ).not.toBeInTheDocument();
    const otherComposer = within(drawer).getByLabelText(
      "Message Codex Builder",
    );
    expect(otherComposer).toHaveValue("");
    expect(otherComposer).not.toBeDisabled();

    // Finish the slow post cleanly.
    slowPostGate.resolve?.();
  });

  it("constrains filterByDefaultAgent picker to the target agent and blocks disabled agents from starting new chats", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();

    // Disable Codex Builder so opening its /agents chat drawer must disable + New Chat.
    await client.updateAgentConfig("agent_codex", { availability: "disabled" });

    render(
      <App
        apiClient={client}
        history={createMemoryHistory({ initialEntries: ["/agents"] })}
      />,
    );

    // 1. Opening chat on disabled Codex Builder disables + New Chat even though other agents are active.
    const disabledCard = await screen.findByRole("article", {
      name: "Agent Codex Builder",
    });
    await user.click(
      within(disabledCard).getByRole("button", { name: "Chat" }),
    );
    const disabledDrawer = await screen.findByRole("dialog", {
      name: "Chat with Codex Builder",
    });
    expect(
      within(disabledDrawer).getByRole("button", { name: "+ New Chat" }),
    ).toBeDisabled();
    await user.keyboard("{Escape}");

    // 2. Opening chat on active CursorCloud Reviewer constrains the agent <select> strictly to that agent.
    const activeCard = await screen.findByRole("article", {
      name: "Agent CursorCloud Reviewer",
    });
    await user.click(within(activeCard).getByRole("button", { name: "Chat" }));
    const activeDrawer = await screen.findByRole("dialog", {
      name: "Chat with CursorCloud Reviewer",
    });
    const rail = within(activeDrawer).getByLabelText("Agent chat sessions list");
    await user.click(within(rail).getByRole("button", { name: "+ New Chat" }));
    const agentSelect = within(activeDrawer).getByLabelText(
      "Agent",
    ) as HTMLSelectElement;
    expect(agentSelect).toBeDisabled();
    expect(agentSelect.options).toHaveLength(1);
    expect(agentSelect.value).toBe("agent_cursor");
  });

  it("resets transient state on scope changes in embedded mode and defers Escape when a modal dialog is open", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    });

    const { rerender } = render(
      <QueryClientProvider client={queryClient}>
        <WorkspaceApiProvider client={client}>
          <AgentChatPanel
            variant="embedded"
            scopeKind="product"
            productId="prod_core"
            productName="Dispatch Core"
          />
          <div role="dialog" aria-modal="true" aria-label="Overlay Modal">
            Modal content
          </div>
        </WorkspaceApiProvider>
      </QueryClientProvider>,
    );

    expect(
      await screen.findByText("How is Dispatch Core looking?"),
    ).toBeInTheDocument();

    // Start renaming and type draft; pressing Escape while an aria-modal dialog is open must NOT cancel rename.
    await user.click(screen.getByRole("button", { name: "Rename" }));
    const renameInput = screen.getByLabelText("Rename chat session");
    await user.type(renameInput, " Draft");
    await user.keyboard("{Escape}");
    expect(screen.getByLabelText("Rename chat session")).toBeInTheDocument();

    // Switching productId scope in embedded mode must cleanly reset rename/draft/active session state.
    rerender(
      <QueryClientProvider client={queryClient}>
        <WorkspaceApiProvider client={client}>
          <AgentChatPanel
            variant="embedded"
            scopeKind="product"
            productId="prod_other"
            productName="Other Product"
          />
        </WorkspaceApiProvider>
      </QueryClientProvider>,
    );

    await waitFor(() => {
      expect(
        screen.queryByLabelText("Rename chat session"),
      ).not.toBeInTheDocument();
    });
    expect(
      await screen.findByText("Other Product Chats"),
    ).toBeInTheDocument();
  });

  it("tracks per-session in-flight sends across overlapping A -> B -> A switches when B settles first", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();

    // Seed a second session for the same agent so we can overlap sends in Session A and Session B.
    const sessionB = await client.createChatSession({
      agent_id: "agent_codex",
      scope_kind: "workspace",
      title: "Session B Parallel",
      pinned: false,
    });

    const originalCreateTurn = client.createChatTurn;
    const postGates = new Map<string, () => void>();
    client.createChatTurn = vi.fn(async (sessionId, body, opts) => {
      await new Promise<void>((resolve) => {
        postGates.set(sessionId, resolve);
      });
      return originalCreateTurn(sessionId, body, opts);
    });

    render(
      <App
        apiClient={client}
        history={createMemoryHistory({ initialEntries: ["/agents"] })}
      />,
    );

    const agentCard = await screen.findByRole("article", {
      name: "Agent Codex Builder",
    });
    await user.click(within(agentCard).getByRole("button", { name: "Chat" }));

    const drawer = await screen.findByRole("dialog", {
      name: "Chat with Codex Builder",
    });
    // Session A ("Dispatch Core · Codex Builder", pinned) is selected first.
    await within(drawer).findByText("How is Dispatch Core looking?");

    // 1. Send in Session A and leave it in flight.
    const composerA = within(drawer).getByLabelText("Message Codex Builder");
    await user.type(composerA, "Slow turn in A{Enter}");
    expect(
      await within(drawer).findByText(/Waiting for Codex Builder to reply/i),
    ).toBeInTheDocument();
    expect(composerA).toBeDisabled();
    expect(
      within(drawer).getByRole("button", { name: "Archive" }),
    ).toBeDisabled();

    // 2. Switch to Session B — B is idle, so composer and Archive are enabled.
    await user.click(
      within(drawer).getByRole("button", { name: /Session B Parallel/ }),
    );
    expect(
      within(drawer).queryByText(/Waiting for Codex Builder to reply/i),
    ).not.toBeInTheDocument();
    const composerB = within(drawer).getByLabelText("Message Codex Builder");
    await waitFor(() => {
      expect(composerB).not.toBeDisabled();
    });

    // 3. Send in Session B and resolve B FIRST while A is still pending.
    await user.type(composerB, "Fast turn in B{Enter}");
    expect(
      await within(drawer).findByText(/Waiting for Codex Builder to reply/i),
    ).toBeInTheDocument();
    await waitFor(() => {
      expect(postGates.has(sessionB.session.id)).toBe(true);
    });
    postGates.get(sessionB.session.id)?.();

    await waitFor(() => {
      expect(
        within(drawer).queryByText(/Waiting for Codex Builder to reply/i),
      ).not.toBeInTheDocument();
    });
    expect(
      await within(drawer).findByText("Fast turn in B"),
    ).toBeInTheDocument();

    // 4. Switch back to Session A — A is STILL in flight, so its waiting banner,
    //    disabled composer, and disabled Archive button must all remain active!
    await user.click(
      within(drawer).getByRole("button", {
        name: /Dispatch Core · Codex Builder/,
      }),
    );
    expect(
      await within(drawer).findByText(/Waiting for Codex Builder to reply/i),
    ).toBeInTheDocument();
    expect(
      within(drawer).getByLabelText("Message Codex Builder"),
    ).toBeDisabled();
    expect(
      within(drawer).getByRole("button", { name: "Archive" }),
    ).toBeDisabled();

    // 5. Resolve Session A — A clears its in-flight state cleanly.
    const sessionAGate = Array.from(postGates.entries()).find(
      ([id]) => id !== sessionB.session.id,
    )?.[1];
    expect(sessionAGate).toBeDefined();
    sessionAGate?.();

    await waitFor(() => {
      expect(
        within(drawer).queryByText(/Waiting for Codex Builder to reply/i),
      ).not.toBeInTheDocument();
    });
    expect(
      await within(drawer).findByText("Slow turn in A"),
    ).toBeInTheDocument();
    expect(
      within(drawer).getByLabelText("Message Codex Builder"),
    ).not.toBeDisabled();
    expect(
      within(drawer).getByRole("button", { name: "Archive" }),
    ).not.toBeDisabled();
  });

  it("guards same-tick double submit, preserves pending state across drawer remount, and surfaces send errors after A -> B -> A switches", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();

    await client.createChatSession({
      agent_id: "agent_codex",
      scope_kind: "workspace",
      title: "Session B Bounce",
      pinned: false,
    });

    const pendingPost: {
      reject: ((err: Error) => void) | null;
    } = { reject: null };
    client.createChatTurn = vi.fn(
      () =>
        new Promise<never>((_, reject) => {
          pendingPost.reject = reject;
        }),
    );

    render(
      <App
        apiClient={client}
        history={createMemoryHistory({ initialEntries: ["/agents"] })}
      />,
    );

    const agentCard = await screen.findByRole("article", {
      name: "Agent Codex Builder",
    });
    await user.click(within(agentCard).getByRole("button", { name: "Chat" }));

    const drawer = await screen.findByRole("dialog", {
      name: "Chat with Codex Builder",
    });
    const transcript = await within(drawer).findByRole("log");
    await within(transcript).findByText("All core checks are green.");

    // 1. Same-tick double submit must only fire createChatTurn once.
    const composer = within(drawer).getByLabelText<HTMLTextAreaElement>(
      "Message Codex Builder",
    );
    await user.type(composer, "Double-tap guard check");
    fireEvent.submit(composer.form!);
    fireEvent.submit(composer.form!);
    expect(
      await within(drawer).findByText(/Waiting for Codex Builder to reply/i),
    ).toBeInTheDocument();
    expect(client.createChatTurn).toHaveBeenCalledTimes(1);

    // 2. Close drawer (unmount AgentChatPanel) and reopen mid-turn: pending state persists via MutationCache.
    await user.keyboard("{Escape}");
    await waitFor(() => {
      expect(
        screen.queryByRole("dialog", { name: "Chat with Codex Builder" }),
      ).not.toBeInTheDocument();
    });
    await user.click(within(agentCard).getByRole("button", { name: "Chat" }));
    const reopenedDrawer = await screen.findByRole("dialog", {
      name: "Chat with Codex Builder",
    });
    expect(
      await within(reopenedDrawer).findByText(
        /Waiting for Codex Builder to reply/i,
      ),
    ).toBeInTheDocument();
    expect(
      within(reopenedDrawer).getByLabelText("Message Codex Builder"),
    ).toBeDisabled();
    expect(
      within(reopenedDrawer).getByRole("button", { name: "Archive" }),
    ).toBeDisabled();

    // 3. Switch A -> B -> A on the reopened drawer, then reject the ORIGINAL pre-remount
    //    request directly (without resending): error banner must surface on A!
    await user.click(
      within(reopenedDrawer).getByRole("button", { name: /Session B Bounce/ }),
    );
    await user.click(
      within(reopenedDrawer).getByRole("button", {
        name: /Dispatch Core · Codex Builder/,
      }),
    );

    pendingPost.reject?.(
      new ApiError(502, "bad_gateway", "upstream chat runtime failed"),
    );

    expect(
      await within(reopenedDrawer).findByText("upstream chat runtime failed"),
    ).toBeInTheDocument();
    expect(client.createChatTurn).toHaveBeenCalledTimes(1);
    expect(
      within(reopenedDrawer).queryByText(/Waiting for Codex Builder to reply/i),
    ).not.toBeInTheDocument();

    // 4. Send again, close drawer so it rejects OFF-SCREEN while unmounted, then reopen:
    //    the unrecovered send error must still surface on reopen!
    const retryComposer = within(reopenedDrawer).getByLabelText(
      "Message Codex Builder",
    );
    await user.type(retryComposer, "Off-screen error check{Enter}");
    expect(
      await within(reopenedDrawer).findByText(
        /Waiting for Codex Builder to reply/i,
      ),
    ).toBeInTheDocument();
    await user.keyboard("{Escape}");
    await waitFor(() => {
      expect(
        screen.queryByRole("dialog", { name: "Chat with Codex Builder" }),
      ).not.toBeInTheDocument();
    });
    pendingPost.reject?.(
      new ApiError(503, "service_unavailable", "off-screen runtime error"),
    );
    await user.click(within(agentCard).getByRole("button", { name: "Chat" }));
    const thirdDrawer = await screen.findByRole("dialog", {
      name: "Chat with Codex Builder",
    });
    expect(
      await within(thirdDrawer).findByText("off-screen runtime error"),
    ).toBeInTheDocument();

    // 5. Send again, close drawer, simulate server committing a detached reply (seq > baselineSeq
    //    with a clock-skewed past timestamp) while the HTTP call rejects off-screen, then reopen:
    //    the recovered reply renders and the stale off-screen error is cleared by monotonic seq.
    const thirdComposer = within(thirdDrawer).getByLabelText(
      "Message Codex Builder",
    );
    await user.type(thirdComposer, "Detached recovery turn{Enter}");
    expect(
      await within(thirdDrawer).findByText(
        /Waiting for Codex Builder to reply/i,
      ),
    ).toBeInTheDocument();
    await user.keyboard("{Escape}");
    await waitFor(() => {
      expect(
        screen.queryByRole("dialog", { name: "Chat with Codex Builder" }),
      ).not.toBeInTheDocument();
    });

    const originalGetSession = client.getChatSession;
    const baseSessionDetail = await originalGetSession("chat_prod_core_1");
    client.getChatSession = vi.fn(async (sessionId, orgIdArg, signal) => {
      if (sessionId === "chat_prod_core_1") {
        return {
          ...baseSessionDetail,
          messages: [
            ...baseSessionDetail.messages,
            {
              id: "cmsg_recovered_3",
              session_id: "chat_prod_core_1",
              seq: 3,
              role: "owner" as const,
              content: "Detached recovery turn",
              status: "completed" as const,
              created_at: "2020-01-01T00:00:00Z",
            },
            {
              id: "cmsg_recovered_4",
              session_id: "chat_prod_core_1",
              seq: 4,
              role: "agent" as const,
              content: "Recovered detached reply",
              status: "completed" as const,
              created_at: "2020-01-01T00:00:01Z",
            },
            {
              id: "cmsg_other_tab_5",
              session_id: "chat_prod_core_1",
              seq: 5,
              role: "owner" as const,
              content: "Subsequent turn from another tab",
              status: "completed" as const,
              created_at: "2020-01-01T00:00:02Z",
            },
          ],
        };
      }
      return originalGetSession(sessionId, orgIdArg, signal);
    });
    pendingPost.reject?.(
      new ApiError(504, "gateway_timeout", "proxy timeout during detached turn"),
    );

    await user.click(within(agentCard).getByRole("button", { name: "Chat" }));
    const fourthDrawer = await screen.findByRole("dialog", {
      name: "Chat with Codex Builder",
    });
    const fourthLog = await within(fourthDrawer).findByRole("log");
    expect(
      await within(fourthLog).findByText("Recovered detached reply"),
    ).toBeInTheDocument();
    await waitFor(() => {
      expect(
        within(fourthDrawer).queryByText("proxy timeout during detached turn"),
      ).not.toBeInTheDocument();
    });

    // 6. A deterministic 4xx rejection (e.g., 409 Conflict from a stale tab) must NOT be
    //    suppressed even when refetch loads another tab's agent reply at seq >= baselineSeq + 2.
    client.getChatSession = vi.fn(async (sessionId, orgIdArg, signal) => {
      if (sessionId === "chat_prod_core_1") {
        return {
          ...baseSessionDetail,
          messages: [
            ...baseSessionDetail.messages,
            {
              id: "cmsg_recovered_3",
              session_id: "chat_prod_core_1",
              seq: 3,
              role: "owner" as const,
              content: "Detached recovery turn",
              status: "completed" as const,
              created_at: "2020-01-01T00:00:00Z",
            },
            {
              id: "cmsg_recovered_4",
              session_id: "chat_prod_core_1",
              seq: 4,
              role: "agent" as const,
              content: "Recovered detached reply",
              status: "completed" as const,
              created_at: "2020-01-01T00:00:01Z",
            },
            {
              id: "cmsg_other_tab_5",
              session_id: "chat_prod_core_1",
              seq: 5,
              role: "owner" as const,
              content: "Subsequent turn from another tab",
              status: "completed" as const,
              created_at: "2020-01-01T00:00:02Z",
            },
            {
              id: "cmsg_other_tab_6",
              session_id: "chat_prod_core_1",
              seq: 6,
              role: "agent" as const,
              content: "Other tab agent reply",
              status: "completed" as const,
              created_at: "2020-01-01T00:00:03Z",
            },
            {
              id: "cmsg_other_tab_7",
              session_id: "chat_prod_core_1",
              seq: 7,
              role: "owner" as const,
              content: "Another tab turn in progress",
              status: "completed" as const,
              created_at: "2020-01-01T00:00:04Z",
            },
            {
              id: "cmsg_other_tab_8",
              session_id: "chat_prod_core_1",
              seq: 8,
              role: "agent" as const,
              content: "Other tab second reply",
              status: "completed" as const,
              created_at: "2020-01-01T00:00:05Z",
            },
          ],
        };
      }
      return originalGetSession(sessionId, orgIdArg, signal);
    });
    const fourthComposer = within(fourthDrawer).getByLabelText(
      "Message Codex Builder",
    );
    await user.type(fourthComposer, "Stale tab conflict{Enter}");
    expect(
      await within(fourthDrawer).findByText(
        /Waiting for Codex Builder to reply/i,
      ),
    ).toBeInTheDocument();
    pendingPost.reject?.(
      new ApiError(
        409,
        "conflict",
        "a chat turn is already in progress for this session",
      ),
    );
    expect(
      await within(fourthLog).findByText("Other tab second reply"),
    ).toBeInTheDocument();
    expect(
      await within(fourthDrawer).findByText(
        "a chat turn is already in progress for this session",
      ),
    ).toBeInTheDocument();
  });

  it("locks Archive while a live turn is running and unlocks once turn_completed arrives over SSE while keeping composer enabled for follow-ups", async () => {
    const { client } = createMockClient();
    let emitEvent:
      | Parameters<DispatchApiClient["openChatSessionStream"]>[1]["onEvent"]
      | null = null;

    client.listChatTurns = vi.fn(async (sessionId) => ({
      session_id: sessionId,
      turns: [
        {
          id: "turn_running_1",
          session_id: sessionId,
          turn_seq: 1,
          mode: "send" as const,
          status: "running" as const,
          created_at: "2026-12-13T18:00:00Z",
        },
      ],
    }));
    client.openChatSessionStream = vi.fn((_sessionId, opts) => {
      emitEvent = opts.onEvent;
      opts.onStateChange?.("open");
      return { close: vi.fn() };
    });

    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    });

    render(
      <QueryClientProvider client={queryClient}>
        <WorkspaceApiProvider client={client}>
          <AgentChatPanel
            variant="embedded"
            scopeKind="product"
            productId="prod_core"
            productName="Dispatch Core"
          />
        </WorkspaceApiProvider>
      </QueryClientProvider>,
    );

    // While running, Archive is disabled, Stop button is shown, and composer stays enabled for follow-up queueing.
    expect(
      await screen.findByText(/Waiting for Codex Builder to reply/i),
    ).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Archive" })).toBeDisabled();
    expect(screen.getByRole("button", { name: "Stop" })).toBeInTheDocument();
    expect(screen.getByLabelText("Message Codex Builder")).not.toBeDisabled();

    // Update turns mock to completed and emit turn_completed over SSE.
    client.listChatTurns = vi.fn(async (sessionId) => ({
      session_id: sessionId,
      turns: [
        {
          id: "turn_running_1",
          session_id: sessionId,
          turn_seq: 1,
          mode: "send" as const,
          status: "completed" as const,
          created_at: "2026-12-13T18:00:00Z",
        },
      ],
    }));
    emitEvent!({
      org_id: "org_demo",
      session_id: "chat_prod_core_1",
      seq: 1,
      turn_id: "turn_running_1",
      event_type: "turn_completed",
      payload: { event_type: "turn_completed", final_text: "Done." },
      created_at: "2026-12-13T18:00:02Z",
    });

    await waitFor(() => {
      expect(screen.getByRole("button", { name: "Archive" })).not.toBeDisabled();
    });
  });

  it("shows an empty harness list when a host reports no installations", async () => {
    const { client } = createMockClient();
    const data = await client.listHosts();
    data.hosts[0]!.installed_runtimes = {
      codex: false,
      antigravity: false,
      cursor_cloud: false,
    };
    vi.mocked(client.listHosts).mockResolvedValue(data);
    render(
      <App
        apiClient={client}
        history={createMemoryHistory({
          initialEntries: ["/settings?tab=hosts"],
        })}
      />,
    );
    const local = await screen.findByRole("region", {
      name: "Available Harnesses on Local Host",
    });
    expect(
      within(local).getByText("No harnesses detected on this host"),
    ).toBeInTheDocument();
    expect(within(local).queryByText("Codex")).not.toBeInTheDocument();
    await userEvent.click(
      await screen.findByRole("link", {
        name: "Configure Antigravity Planner",
      }),
    );
    expect(
      await screen.findByRole("dialog", {
        name: "Agent Settings — Antigravity Planner",
      }),
    ).toBeInTheDocument();
  });

  it("dismisses deep-linked settings, discards drafts, and hides worker token controls", async () => {
    const { client } = createMockClient();
    const user = userEvent.setup();
    const history = createMemoryHistory({
      initialEntries: ["/agents?configure=agent_cursor"],
    });
    render(<App apiClient={client} history={history} />);
    const dialog = await screen.findByRole("dialog", {
      name: "Agent Settings — CursorCloud Reviewer",
    });
    expect(dialog).toHaveAttribute("aria-modal", "true");
    await user.clear(agentSettings().getByLabelText("Name"));
    await user.keyboard("{Escape}");
    expect(dialog).not.toBeInTheDocument();
    await waitFor(() => expect(history.location.search).toBe(""));
    const card = screen.getByLabelText("Agent CursorCloud Reviewer");
    const configure = within(card).getByRole("button", { name: "Configure" });
    await user.click(configure);
    expect(agentSettings().getByLabelText("Name")).toHaveValue(
      "CursorCloud Reviewer",
    );
    expect(
      agentSettings().queryByRole("button", { name: "Rotate Worker Token" }),
    ).not.toBeInTheDocument();
    await user.click(agentSettings().getByRole("button", { name: "Cancel" }));
    expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
    await user.click(configure);
    await user.click(screen.getByRole("dialog"));
    expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
    expect(client.updateAgentConfig).not.toHaveBeenCalled();
  });

  it("loads, edits and resets a harness policy without losing another harness draft", async () => {
    const { client } = createMockClient();
    const user = userEvent.setup();
    const history = createMemoryHistory({ initialEntries: ["/settings"] });
    const policy = await client.getModelPolicy();
    policy.policies[0]!.allowed_models = ["original"];
    vi.mocked(client.getModelPolicy).mockImplementation(async () =>
      structuredClone(policy),
    );
    vi.mocked(client.updateModelPolicy).mockImplementation(async (body) => {
      policy.policies.find(
        (item) => item.runtime_kind === body.runtime_kind,
      )!.allowed_models = body.allowed_models;
      return structuredClone(policy);
    });
    render(<App apiClient={client} history={history} />);
    await user.click(await screen.findByRole("tab", { name: "Models" }));
    const codex = within(
      await screen.findByRole("region", { name: "Codex model policy" }),
    );
    expect(history.location.search).toContain("tab=models");
    expect(codex.getByText("Restricted · 1 allowed")).toBeInTheDocument();
    await user.type(screen.getByLabelText("Cursor model IDs"), "draft{Enter}");
    await user.click(codex.getByRole("button", { name: "Remove original" }));
    const input = codex.getByLabelText("Codex model IDs");
    await user.type(input, " one, two  one {Enter}");
    await user.type(input, "two,three");
    await user.click(codex.getByRole("button", { name: "Add" }));
    vi.mocked(client.updateModelPolicy).mockRejectedValueOnce(
      new TypeError("offline"),
    );
    await user.click(codex.getByRole("button", { name: "Save Policy" }));
    expect(await codex.findByRole("alert")).toHaveTextContent(
      "Check your connection",
    );
    await user.click(codex.getByRole("button", { name: "Save Policy" }));
    expect(await codex.findByText("Policy saved.")).toBeInTheDocument();
    expect(client.updateModelPolicy).toHaveBeenLastCalledWith(
      { runtime_kind: "codex", allowed_models: ["one", "two", "three"] },
      { orgId: "org_demo" },
    );
    expect(codex.getByText("Restricted · 3 allowed")).toBeInTheDocument();
    await user.click(
      codex.getByRole("button", { name: "Reset to Unrestricted" }),
    );
    expect(
      await codex.findByText("Unrestricted — all models allowed"),
    ).toBeInTheDocument();
    expect(client.updateModelPolicy).toHaveBeenLastCalledWith(
      { runtime_kind: "codex", allowed_models: [] },
      { orgId: "org_demo" },
    );
    expect(
      screen.getByRole("button", { name: "Remove draft" }),
    ).toBeInTheDocument();
  });

  it("recovers from an unauthorized Models tab request", async () => {
    const { client } = createMockClient();
    vi.mocked(client.getModelPolicy).mockRejectedValueOnce(
      new ApiError(401, "unauthorized", "Expired"),
    );
    render(
      <App
        apiClient={client}
        history={createMemoryHistory({
          initialEntries: ["/settings?tab=models"],
        })}
      />,
    );
    const error = await screen.findByRole("alert");
    expect(error).toHaveTextContent("Sign in again");
    await userEvent.click(within(error).getByRole("button", { name: "Retry" }));
    expect(
      await screen.findByLabelText("Antigravity model IDs"),
    ).toBeInTheDocument();
  });

  it("renders Settings -> Hosts with Local Host, Linked Remote Hosts, pairing modal, rename, and unlink", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();
    const history = createMemoryHistory({
      initialEntries: ["/settings?tab=hosts"],
    });
    render(<App apiClient={client} history={history} />);

    // Built-in Local Host + linked remote host render with online pills & CLI chips.
    const localCard = await screen.findByLabelText("Host Local Host");
    expect(
      within(localCard).getByText("Control Plane · Local"),
    ).toBeInTheDocument();
    expect(within(localCard).getByText("Online")).toBeInTheDocument();
    expect(
      within(localCard).queryByRole("button", { name: "Unlink / Revoke" }),
    ).not.toBeInTheDocument();

    const remoteCard = await screen.findByLabelText("Host Worker Node A");
    expect(within(remoteCard).getByText("Linked Remote")).toBeInTheDocument();
    expect(within(remoteCard).getByText("Online")).toBeInTheDocument();

    for (const card of [localCard, remoteCard]) {
      expect(within(card).getByText("Available Harnesses")).toBeInTheDocument();
    }
    expect(
      within(localCard).queryByText("Built-in control plane host"),
    ).not.toBeInTheDocument();
    expect(
      within(localCard).getByRole("button", { name: "Rename" }),
    ).toBeInTheDocument();
    const harnesses = within(remoteCard).getByRole("region", {
      name: "Available Harnesses on Worker Node A",
    });
    expect(within(harnesses).getByText("Codex")).toBeInTheDocument();
    expect(within(harnesses).getByText("Antigravity")).toBeInTheDocument();
    expect(within(harnesses).queryByText("Cursor")).not.toBeInTheDocument();

    // Open + Link Remote Host modal -> generates one-time dispatch-host link command.
    await user.click(
      screen.getByRole("button", { name: "+ Link Remote Host" }),
    );
    const linkModal = await screen.findByRole("dialog", {
      name: "Link Remote Host",
    });
    await user.type(
      within(linkModal).getByLabelText("Host name (optional)"),
      "GPU Runner",
    );
    await user.click(
      within(linkModal).getByRole("button", {
        name: "Generate Pairing Command",
      }),
    );
    expect(
      await within(linkModal).findByText(
        /dispatch-host link --server https:\/\/dispatch\.example\.test --token dpair_mock_onetime_token_123 --name 'GPU Runner'/i,
      ),
    ).toBeInTheDocument();
    expect(
      within(linkModal).getByRole("button", { name: "Copy Command" }),
    ).toBeInTheDocument();
    await user.click(within(linkModal).getByRole("button", { name: "Done" }));

    // Out-of-range limit shows inline validation error without hitting the API.
    const localLimitInput = within(localCard).getByLabelText(
      "Max Concurrent Agents for Local Host",
    );
    expect(within(localCard).getByText("Unlimited")).toBeInTheDocument();
    await user.clear(localLimitInput);
    await user.type(localLimitInput, "0");
    await user.click(
      within(localCard).getByRole("button", { name: "Save Limit" }),
    );
    expect(
      await within(localCard).findByText(
        /Max concurrent agents must be between 1 and 64/i,
      ),
    ).toBeInTheDocument();
    expect(client.updateHost).not.toHaveBeenCalled();

    // Active + queued live telemetry readout renders cleanly on remote card.
    expect(
      within(remoteCard).getByText("1 / 2 running · 1 queued"),
    ).toBeInTheDocument();

    // Configure Max Concurrent Agents on Local Host (set -> clear).
    await user.clear(localLimitInput);
    await user.type(localLimitInput, "1");
    await user.click(
      within(localCard).getByRole("button", { name: "Save Limit" }),
    );
    expect(client.updateHost).toHaveBeenCalledWith("host_local", {
      max_concurrent_runs: 1,
    });
    expect(
      await within(localCard).findByText("Limit: 1 concurrent"),
    ).toBeInTheDocument();

    // Local Host and linked remote hosts with a limit each offer one Unlimited button. It is not
    // part of the limit form, so it can never submit the number typed there.
    for (const card of [localCard, remoteCard]) {
      const unlimited = within(card).getByRole<HTMLButtonElement>("button", {
        name: "Unlimited",
      });
      expect(unlimited.form).toBeNull();
      expect(
        within(card).getByRole("button", { name: "Rename" }),
      ).toBeInTheDocument();
    }

    // Failed Unlimited PATCH must preserve the input draft instead of blanking it out.
    vi.mocked(client.updateHost).mockRejectedValueOnce(
      new ApiError(500, "internal_error", "Transient host update failure"),
    );
    await user.click(
      within(localCard).getByRole("button", { name: "Unlimited" }),
    );
    expect(
      await within(localCard).findByText("Transient host update failure"),
    ).toBeInTheDocument();
    expect(localLimitInput).toHaveValue(1);

    // Clicking Unlimited clears max_concurrent_runs cleanly once API succeeds.
    await user.click(
      within(localCard).getByRole("button", { name: "Unlimited" }),
    );
    expect(client.updateHost).toHaveBeenCalledWith("host_local", {
      clear_max_concurrent_runs: true,
    });
    expect(
      await within(localCard).findByText("Unlimited"),
    ).toBeInTheDocument();

    // Rename remote host inline.
    await user.click(
      within(remoteCard).getByRole("button", { name: "Rename" }),
    );
    const renameInput = within(remoteCard).getByLabelText(
      "Rename host Worker Node A",
    );
    await user.clear(renameInput);
    await user.type(renameInput, "Worker Node Prime");
    await user.click(within(remoteCard).getByRole("button", { name: "Save" }));
    expect(client.updateHost).toHaveBeenCalledWith("host_remote_1", {
      name: "Worker Node Prime",
    });

    // Unlink / Revoke remote host with confirmation.
    const renamedCard = await screen.findByLabelText("Host Worker Node Prime");
    await user.click(
      within(renamedCard).getByRole("button", { name: "Unlink / Revoke" }),
    );
    await user.click(
      within(renamedCard).getByRole("button", { name: "Confirm Unlink" }),
    );
    expect(client.unlinkHost).toHaveBeenCalledWith("host_remote_1");
  });

  it("supports Hire Agent host+harness selection, per-agent single-harness Browser OAuth in Agent Settings, and Sign Out", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();
    const history = createMemoryHistory({ initialEntries: ["/agents"] });
    render(
      <StrictMode>
        <App apiClient={client} history={history} />
      </StrictMode>,
    );

    // Existing agent card shows assigned host + per-agent auth status pill.
    const agyAgentCard = await screen.findByLabelText(
      "Agent Antigravity Planner",
    );
    expect(within(agyAgentCard).getByText("Worker Node A")).toBeInTheDocument();
    const authPill = await within(agyAgentCard).findByRole("button", {
      name: "Auth Required",
    });

    // Clicking the per-agent auth status pill opens Agent Settings with single-harness auth panel!
    await user.click(authPill);
    const authPanel = await agentSettings().findByLabelText(
      "Single-Harness Authentication for Antigravity Planner",
    );
    expect(
      within(authPanel).getByText(/Authenticating on/i),
    ).toBeInTheDocument();
    expect(within(authPanel).getByText("Worker Node A")).toBeInTheDocument();

    // Open Browser OAuth modal -> raw OAuth URL never shown, Open in Browser + Copy Link shown.
    await user.click(
      within(authPanel).getByRole("button", { name: "Sign In with Browser" }),
    );
    const modal = await screen.findByRole("dialog", {
      name: "Sign in to Antigravity — Antigravity Planner",
    });
    expect(client.startAgentAuth).toHaveBeenCalledTimes(1);
    expect(
      within(modal).queryByText(
        "https://accounts.google.com/o/oauth2/v2/auth?client_id=demo",
      ),
    ).not.toBeInTheDocument();
    expect(
      within(modal).getByRole("link", { name: "Open in Browser" }),
    ).toHaveAttribute(
      "href",
      "https://accounts.google.com/o/oauth2/v2/auth?client_id=demo",
    );
    expect(
      within(modal).getByRole("button", { name: "Copy Link" }),
    ).toBeInTheDocument();

    // Submit Antigravity code -> immediately shows Authenticating… spinner while polling for completion.
    vi.mocked(client.submitAgentAuthCode).mockImplementationOnce(async () => {
      vi.mocked(client.getAgentAuthStatus).mockResolvedValueOnce({
        agent_id: "agent_antigravity",
        runtime_kind: "antigravity",
        host_id: "host_remote_1",
        host_status: "online",
        status: "connected",
        account_hint: "planner@example.com",
        session: {
          session_id: "pauth_agent_antigravity_1",
          runtime_kind: "antigravity",
          status: "completed",
          auth_url:
            "https://accounts.google.com/o/oauth2/v2/auth?client_id=demo",
          needs_code_input: true,
          started_at: "2026-12-13T18:00:00Z",
          updated_at: "2026-12-13T18:00:03Z",
          expires_at: "2026-12-13T18:05:00Z",
        },
      });
      return {
        session_id: "pauth_agent_antigravity_1",
        runtime_kind: "antigravity",
        status: "awaiting_browser",
        auth_url:
          "https://accounts.google.com/o/oauth2/v2/auth?client_id=demo",
        needs_code_input: true,
        started_at: "2026-12-13T18:00:00Z",
        updated_at: "2026-12-13T18:00:02Z",
        expires_at: "2026-12-13T18:05:00Z",
      };
    });
    await user.type(
      within(modal).getByLabelText("Paste Authorization Code"),
      "4/0A-agent-code",
    );
    await user.click(
      within(modal).getByRole("button", { name: "Submit Code" }),
    );
    expect(await within(modal).findByText(/Authenticating…/i)).toBeInTheDocument();
    expect(
      await within(modal).findByText(/Connected!/i, {}, { timeout: 4000 }),
    ).toBeInTheDocument();
    await user.click(within(modal).getByRole("button", { name: "Done" }));

    // Test Connection & Sign Out (strictly Sign Out, never Disconnect).
    await user.click(
      within(authPanel).getByRole("button", { name: "Test Connection" }),
    );
    expect(client.testAgentAuth).toHaveBeenCalledWith("agent_antigravity");
    await user.click(
      await within(authPanel).findByRole("button", { name: "Sign Out" }),
    );
    expect(client.signOutAgentAuth).toHaveBeenCalledWith("agent_antigravity");

    await user.click(agentSettings().getByRole("button", { name: "Cancel" }));

    // Hire Agent modal lets operator pick Host + 1 Harness and opens Agent Settings right after hiring.
    await user.click(screen.getByRole("button", { name: /^Hire Agent$/i }));
    const hireDialog = await screen.findByRole("dialog", { name: "Hire Agent" });
    await user.type(
      within(hireDialog).getByLabelText("Name"),
      "Remote Coder",
    );
    await user.selectOptions(
      within(hireDialog).getByLabelText("Host"),
      "host_remote_1",
    );
    await user.selectOptions(
      within(hireDialog).getByLabelText("Harness (1 per agent)"),
      "cursor_cloud",
    );
    // Worker Node A does not have Cursor CLI installed -> clear warning shown.
    expect(
      within(hireDialog).getByText(/CLI was not detected on/i),
    ).toBeInTheDocument();
    await user.selectOptions(
      within(hireDialog).getByLabelText("Harness (1 per agent)"),
      "codex",
    );
    await user.click(
      within(hireDialog).getByRole("button", { name: "Hire Agent" }),
    );
    await waitFor(() => {
      expect(client.createAgent).toHaveBeenCalledWith(
        expect.objectContaining({
          name: "Remote Coder",
          host_id: "host_remote_1",
          runtime_kind: "codex",
        }),
      );
    });
  });

  it("supports Team reassignment, empty/error Hire guards, autonomy editing, and Settings tab sync", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();

    // Verify Team reassignment via agent's own Agent Settings panel calls
    // updateAgentConfig with team_id.
    const baseAgents = await client.listAgentsAndTeams();
    vi.mocked(client.listAgentsAndTeams).mockResolvedValue({
      ...baseAgents,
      teams: [
        ...baseAgents.teams,
        {
          id: "team_platform",
          org_id: "org_demo",
          name: "Platform",
          key: "PLAT",
          agent_count: 0,
        },
      ],
    });
    const reassignHistory = createMemoryHistory({
      initialEntries: ["/agents"],
    });
    const reassignRender = render(
      <App apiClient={client} history={reassignHistory} />,
    );
    const agyCardAfter = await within(reassignRender.container).findByLabelText(
      "Agent Antigravity Planner",
    );
    await user.click(
      within(agyCardAfter).getByRole("button", { name: "Configure" }),
    );
    await user.selectOptions(
      agentSettings().getByLabelText("Team"),
      "team_platform",
    );
    await user.click(
      agentSettings().getByRole("button", { name: "Save Config" }),
    );
    await waitFor(() => {
      expect(client.updateAgentConfig).toHaveBeenCalledWith(
        "agent_antigravity",
        expect.objectContaining({
          team_id: "team_platform",
        }),
      );
    });
    reassignRender.unmount();

    // When no teams exist, Hire Agent modal shows an upfront notice and disables submit.
    vi.mocked(client.listAgentsAndTeams).mockResolvedValue({
      org_id: "org_demo",
      teams: [],
      agents: [],
    });
    const emptyHistory = createMemoryHistory({ initialEntries: ["/agents"] });
    const emptyRender = render(
      <App apiClient={client} history={emptyHistory} />,
    );
    await user.click(
      await within(emptyRender.container).findByRole("button", {
        name: /^Hire Agent$/i,
      }),
    );
    const emptyDialog = await screen.findByRole("dialog", {
      name: "Hire Agent",
    });
    expect(
      within(emptyDialog).getByText("Create a team before hiring an agent."),
    ).toBeInTheDocument();
    expect(
      within(emptyDialog).getByRole("button", { name: "Hire Agent" }),
    ).toBeDisabled();
    emptyRender.unmount();

    // Verify per-agent chat_autonomy_mode in both Hire modal and Agent Settings dialog.
    const { client: autonomyClient } = createMockClient();
    const autonomyRender = render(
      <App
        apiClient={autonomyClient}
        history={createMemoryHistory({ initialEntries: ["/agents"] })}
      />,
    );
    const codexAgentCard = await within(autonomyRender.container).findByLabelText(
      "Agent Codex Builder",
    );
    await user.click(
      within(codexAgentCard).getByRole("button", { name: "Configure" }),
    );
    const editAutonomySelect = agentSettings().getByLabelText(
      "Chat Autonomy Mode",
    );
    await user.selectOptions(editAutonomySelect, "plan_read_only");
    await user.click(
      agentSettings().getByRole("button", { name: "Save Config" }),
    );
    await waitFor(() => {
      expect(autonomyClient.updateAgentConfig).toHaveBeenCalledWith(
        "agent_codex",
        expect.objectContaining({
          chat_autonomy_mode: "plan_read_only",
        }),
      );
    });
    autonomyRender.unmount();

    // Settings tab clicks sync `?tab=` and navigating back to `/settings` (no `?tab=`) resets to General.
    const { client: settingsClient } = createMockClient();
    const settingsHistory = createMemoryHistory({
      initialEntries: ["/settings?tab=hosts"],
    });
    const settingsRender = render(
      <App apiClient={settingsClient} history={settingsHistory} />,
    );
    expect(
      await within(settingsRender.container).findByLabelText("Host Local Host"),
    ).toBeInTheDocument();
    await user.click(
      within(settingsRender.container).getByRole("tab", { name: /Linear Sync/i }),
    );
    await waitFor(() => {
      expect(settingsHistory.location.search).toContain("tab=linear");
    });
    settingsHistory.push("/settings");
    await waitFor(() => {
      expect(
        within(settingsRender.container).getByRole("tab", { name: /General/i }),
      ).toHaveAttribute("aria-selected", "true");
    });
    settingsRender.unmount();
  });

  it("blocks unsafe javascript: OAuth URLs, supports Codex device-code copy, revoked-host reassignment, and Chat Hub host_offline vs unauth banners", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();

    // 1. Revoked host synthetic option allows cleanly reassigning an agent back to Local Host,
    // AND unsafe `javascript:` OAuth URL is blocked while Codex device code can be copied.
    const baseRoster = await client.listAgentsAndTeams();
    vi.mocked(client.listAgentsAndTeams).mockResolvedValue({
      ...baseRoster,
      agents: baseRoster.agents.map((a) =>
        a.id === "agent_codex"
          ? {
              ...a,
              active_execution: undefined,
              presence: "idle" as const,
              host_id: "host_revoked_99",
              host_name: "Retired Box",
              host_kind: "remote" as const,
              host_status: "offline" as const,
              harness_auth_status: "host_offline" as const,
            }
          : a,
      ),
    });

    const writeTextMock = vi.fn(async () => {});
    Object.defineProperty(navigator, "clipboard", {
      value: { writeText: writeTextMock },
      configurable: true,
    });

    const agentsHistory = createMemoryHistory({ initialEntries: ["/agents"] });
    const agentsView = render(
      <App apiClient={client} history={agentsHistory} />,
    );
    const codexCard = await within(agentsView.container).findByLabelText(
      "Agent Codex Builder",
    );
    await user.click(
      within(codexCard).getByRole("button", { name: "Configure" }),
    );
    const hostSelect = agentSettings().getByLabelText("Assigned Host");
    expect(
      within(hostSelect).getByRole("option", {
        name: /Retired Box \(Offline \/ Revoked\)/i,
      }),
    ).toBeInTheDocument();
    await user.selectOptions(hostSelect, "host_local");
    expect(agentSettings().getByLabelText("Model")).not.toBeDisabled();
    expect(
      agentSettings().getByRole("button", { name: /Refresh/ }),
    ).not.toBeDisabled();
    await user.click(
      agentSettings().getByRole("button", { name: "Save Config" }),
    );
    await waitFor(() => {
      expect(client.updateAgentConfig).toHaveBeenCalledWith(
        "agent_codex",
        expect.objectContaining({
          host_id: "host_local",
          clear_model: undefined,
        }),
      );
    });
    agentsView.unmount();

    // 2. Unsafe `javascript:` URL blocked + Codex device code copy works in Browser OAuth modal.
    const { client: oauthClient } = createMockClient();
    vi.mocked(oauthClient.startAgentAuth).mockResolvedValue({
      session_id: "asess_unsafe_1",
      runtime_kind: "codex",
      status: "awaiting_browser",
      auth_url: "javascript:alert(1)",
      device_code: "ABCD-EFGH",
      needs_code_input: false,
      started_at: "2026-12-13T18:00:00Z",
      updated_at: "2026-12-13T18:00:00Z",
      expires_at: "2026-12-13T18:10:00Z",
    });
    const oauthRender = render(
      <App
        apiClient={oauthClient}
        history={createMemoryHistory({
          initialEntries: ["/agents?agentId=agent_codex"],
        })}
      />,
    );
    const oauthCodexCard = await within(oauthRender.container).findByRole("dialog", {
      name: "Agent Settings — Codex Builder",
    });
    const authPanel = await within(oauthCodexCard).findByLabelText(
      "Single-Harness Authentication for Codex Builder",
    );
    await user.click(
      within(authPanel).getByRole("button", { name: /Sign In with Browser/i }),
    );
    const modal = await screen.findByRole("dialog", { name: /Sign in to Codex/ });
    expect(
      within(modal).getByText(/blocked it for security/i),
    ).toBeInTheDocument();
    expect(
      within(modal).queryByRole("link", { name: "Open in Browser" }),
    ).not.toBeInTheDocument();
    expect(within(modal).getByText("ABCD-EFGH")).toBeInTheDocument();
    await user.click(within(modal).getByRole("button", { name: "Copy Code" }));
    expect(writeTextMock).toHaveBeenCalledWith("ABCD-EFGH");
    oauthRender.unmount();

    // 3. Chat Hub renders distinct `host_offline` banner (links to Settings -> Hosts) vs
    // unauthenticated banner (links to Agent Settings `/agents?configure=...`).
    const { client: hubClient } = createMockClient();
    const hubRoster = await hubClient.listAgentsAndTeams();
    vi.mocked(hubClient.listAgentsAndTeams).mockResolvedValue({
      ...hubRoster,
      agents: hubRoster.agents.map((a) =>
        a.id === "agent_codex"
          ? {
              ...a,
              host_id: "host_remote_1",
              host_name: "Worker Node A",
              host_kind: "remote" as const,
              host_status: "offline" as const,
              harness_auth_status: "host_offline" as const,
            }
          : a,
      ),
    });
    const hubHistory = createMemoryHistory({
      initialEntries: ["/chat"],
    });
    const hubRender = render(
      <App apiClient={hubClient} history={hubHistory} />,
    );
    expect(
      await within(hubRender.container).findByText(/is currently offline\./i),
    ).toBeInTheDocument();
    expect(
      within(hubRender.container).getByText("Worker Node A"),
    ).toBeInTheDocument();
    await user.click(
      within(hubRender.container).getByRole("button", {
        name: /Open Settings → Hosts/i,
      }),
    );
    await waitFor(() => {
      expect(hubHistory.location.pathname).toBe("/settings");
      expect(hubHistory.location.search).toContain("tab=hosts");
    });
    hubRender.unmount();

    // 4. Unauthenticated agent on an online host renders Agent Settings banner linking to `/agents?configure=...`.
    const { client: unauthHubClient } = createMockClient();
    const unauthRoster = await unauthHubClient.listAgentsAndTeams();
    vi.mocked(unauthHubClient.listAgentsAndTeams).mockResolvedValue({
      ...unauthRoster,
      agents: unauthRoster.agents.map((a) =>
        a.id === "agent_codex"
          ? {
              ...a,
              host_id: "host_local",
              host_name: "Local Host",
              host_kind: "local" as const,
              host_status: "online" as const,
              harness_auth_status: "auth_required" as const,
            }
          : a,
      ),
    });
    const unauthHubHistory = createMemoryHistory({
      initialEntries: ["/chat"],
    });
    const unauthHubRender = render(
      <App apiClient={unauthHubClient} history={unauthHubHistory} />,
    );
    await user.click(
      await within(unauthHubRender.container).findByRole("button", {
        name: /Open Agent Settings/i,
      }),
    );
    await waitFor(() => {
      expect(unauthHubHistory.location.pathname).toBe("/agents");
      expect(unauthHubHistory.location.search).toContain("configure=agent_codex");
    });
    expect(await screen.findByRole("dialog", {
      name: "Agent Settings — Codex Builder",
    })).toBeInTheDocument();
    unauthHubRender.unmount();
  });

  it("gates Auto-Approve to Codex, exposes Full Access on all harnesses, and streamlines Hire Agent & Agent Settings", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();
    const history = createMemoryHistory({ initialEntries: ["/agents"] });
    render(<App apiClient={client} history={history} />);

    // Open Hire Agent modal
    await user.click(
      await screen.findByRole("button", { name: "Hire Agent" }),
    );
    const hireDialog = await screen.findByRole("dialog", {
      name: "Hire Agent",
    });

    // Model, Profile, and redundant harness detection pills are omitted; post-hire note stays.
    expect(
      within(hireDialog).queryByLabelText(/Model/i),
    ).not.toBeInTheDocument();
    expect(
      within(hireDialog).queryByLabelText(/Profile/i),
    ).not.toBeInTheDocument();
    expect(
      within(hireDialog).queryByLabelText(/Installed harnesses on/i),
    ).not.toBeInTheDocument();
    expect(
      within(hireDialog).getByText(
        /After hiring, Agent Settings will open immediately/i,
      ),
    ).toBeInTheDocument();

    const hireRuntimeSelect = within(hireDialog).getByLabelText(
      "Harness (1 per agent)",
    );
    const hireAutonomySelect = within(hireDialog).getByLabelText(
      "Chat Autonomy Mode",
    ) as HTMLSelectElement;

    // Default harness is Codex: Auto-Approve and Full Access are both available.
    expect(
      within(hireAutonomySelect).getByRole("option", { name: "Auto-Approve" }),
    ).toBeInTheDocument();
    expect(
      within(hireAutonomySelect).getByRole("option", { name: "Full Access" }),
    ).toBeInTheDocument();

    await user.selectOptions(hireAutonomySelect, "auto_approve");
    expect(hireAutonomySelect.value).toBe("auto_approve");

    // Switching harness to Antigravity hides Auto-Approve and steps down to Approval-Required,
    // while keeping Full Access available.
    await user.selectOptions(hireRuntimeSelect, "antigravity");
    expect(
      within(hireAutonomySelect).queryByRole("option", {
        name: "Auto-Approve",
      }),
    ).not.toBeInTheDocument();
    expect(
      within(hireAutonomySelect).getByRole("option", { name: "Full Access" }),
    ).toBeInTheDocument();
    expect(hireAutonomySelect.value).toBe("approval_required");

    // Switching harness to Cursor Cloud also hides Auto-Approve and keeps Full Access.
    await user.selectOptions(hireRuntimeSelect, "cursor_cloud");
    expect(
      within(hireAutonomySelect).queryByRole("option", {
        name: "Auto-Approve",
      }),
    ).not.toBeInTheDocument();
    await user.selectOptions(hireAutonomySelect, "full_access");
    expect(hireAutonomySelect.value).toBe("full_access");

    await user.type(within(hireDialog).getByLabelText("Name"), "Full Access Bot");
    await user.click(
      within(hireDialog).getByRole("button", { name: "Hire Agent" }),
    );
    await waitFor(() => {
      expect(client.createAgent).toHaveBeenCalledWith(
        expect.objectContaining({
          name: "Full Access Bot",
          runtime_kind: "cursor_cloud",
          chat_autonomy_mode: "full_access",
        }),
      );
    });

    await screen.findByRole("dialog", { name: /Agent Settings — Full Access Bot/ });
    await user.click(agentSettings().getByRole("button", { name: "Cancel" }));

    // Open Agent Settings for an idle agent (`CursorCloud Reviewer`): Profile input is hidden,
    // Auto-Approve is absent on Cursor Cloud, appears when switching Harness to Codex, steps
    // down when switching to Antigravity, and Full Access saves cleanly.
    const agentCard = await screen.findByLabelText("Agent CursorCloud Reviewer");
    await user.click(
      within(agentCard).getByRole("button", { name: "Configure" }),
    );
    expect(agentSettings().queryByLabelText("Profile")).not.toBeInTheDocument();
    const editHarness = agentSettings().getByLabelText("Harness");
    const editAutonomy = agentSettings().getByLabelText(
      "Chat Autonomy Mode",
    ) as HTMLSelectElement;
    expect(
      within(editAutonomy).queryByRole("option", { name: "Auto-Approve" }),
    ).not.toBeInTheDocument();
    await user.selectOptions(editHarness, "codex");
    expect(
      within(editAutonomy).getByRole("option", { name: "Auto-Approve" }),
    ).toBeInTheDocument();
    await user.selectOptions(editAutonomy, "auto_approve");
    await user.selectOptions(editHarness, "antigravity");
    expect(
      within(editAutonomy).queryByRole("option", { name: "Auto-Approve" }),
    ).not.toBeInTheDocument();
    expect(editAutonomy.value).toBe("approval_required");
    await user.selectOptions(editAutonomy, "full_access");
    await user.click(
      agentSettings().getByRole("button", { name: "Save Config" }),
    );
    await waitFor(() => {
      expect(client.updateAgentConfig).toHaveBeenCalledWith(
        "agent_cursor",
        expect.objectContaining({
          runtime_kind: "antigravity",
          chat_autonomy_mode: "full_access",
        }),
      );
    });
  });

  it("loads live per-agent models into the Agent Settings dropdown, handles auth/offline hints, and saves selected model", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();

    vi.mocked(client.listAgentModels).mockImplementation(async (agentId) => {
      if (agentId === "agent_cursor") {
        return {
          agent_id: agentId,
          runtime_kind: "cursor_cloud",
          host_id: "host_local",
          host_name: "Local Host",
          host_status: "online",
          status: "ok",
          models: [
            {
              id: "claude-4-sonnet",
              display_name: "Claude 4 Sonnet",
              is_default: true,
            },
            {
              id: "gpt-5",
              display_name: "GPT-5",
              is_default: false,
            },
          ],
          allowlist_active: true,
          current_model: "legacy-pinned-model",
        };
      }
      return {
        agent_id: agentId,
        runtime_kind: "codex",
        host_id: "host_worker_1",
        host_name: "Worker 1",
        host_status: "offline",
        status: "host_offline",
        models: [],
        allowlist_active: false,
      };
    });

    const history = createMemoryHistory({ initialEntries: ["/agents"] });
    render(<App apiClient={client} history={history} />);

    const agentCard = await screen.findByLabelText("Agent CursorCloud Reviewer");
    await user.click(
      within(agentCard).getByRole("button", { name: "Configure" }),
    );

    const modelSelect = (await agentSettings().findByLabelText(
      "Model",
    )) as HTMLSelectElement;

    // Live options plus allowlist hint appear, and "Default (harness default)" is omitted
    // while an organization allowlist is active.
    await waitFor(() => {
      expect(
        within(modelSelect).getByRole("option", {
          name: "Claude 4 Sonnet (default)",
        }),
      ).toBeInTheDocument();
      expect(
        within(modelSelect).getByRole("option", { name: "GPT-5" }),
      ).toBeInTheDocument();
    });
    expect(
      within(modelSelect).queryByRole("option", {
        name: "Default (harness default)",
      }),
    ).not.toBeInTheDocument();
    expect(
      agentSettings().getByText(/Filtered by organization model policy/i),
    ).toBeInTheDocument();

    // Selecting a live model and clicking Save Config persists the chosen model ID.
    await user.selectOptions(modelSelect, "gpt-5");
    expect(modelSelect.value).toBe("gpt-5");

    // Clicking Refresh re-fetches live models from the agent's host.
    const callsBeforeRefresh = vi.mocked(client.listAgentModels).mock.calls
      .length;
    await user.click(
      agentSettings().getByRole("button", { name: "Refresh" }),
    );
    await waitFor(() => {
      expect(vi.mocked(client.listAgentModels).mock.calls.length).toBeGreaterThan(
        callsBeforeRefresh,
      );
    });

    await user.click(
      agentSettings().getByRole("button", { name: "Save Config" }),
    );
    await waitFor(() => {
      expect(client.updateAgentConfig).toHaveBeenCalledWith(
        "agent_cursor",
        expect.objectContaining({
          model: "gpt-5",
          clear_model: undefined,
        }),
      );
    });

    // Saving an unrelated change (pausing) on an agent with an unchanged pinned model
    // omits BOTH `model` and `clear_model` from PATCH /api/v1/agents/{id}.
    vi.mocked(client.updateAgentConfig).mockClear();
    await user.click(
      within(agentCard).getByRole("button", { name: "Configure" }),
    );
    await user.selectOptions(
      agentSettings().getByLabelText("Availability"),
      "paused",
    );
    await user.click(
      agentSettings().getByRole("button", { name: "Save Config" }),
    );
    await waitFor(() => {
      expect(client.updateAgentConfig).toHaveBeenCalledTimes(1);
    });
    const pauseCallPayload = vi.mocked(client.updateAgentConfig).mock.calls[0]?.[1];
    expect(pauseCallPayload?.availability).toBe("paused");
    expect(pauseCallPayload?.model).toBeUndefined();
    expect(pauseCallPayload?.clear_model).toBeUndefined();

    // Opening an agent on an offline host displays the offline hint without failing,
    // and selecting "Default (harness default)" on a saved-model agent keeps the select
    // enabled and retains the `(Current)` option until saved.
    const codexCard = await screen.findByLabelText("Agent Codex Builder");
    await user.click(
      within(codexCard).getByRole("button", { name: "Configure" }),
    );
    expect(
      await agentSettings().findByText(/Host Worker 1 is offline/i),
    ).toBeInTheDocument();
    const codexModelSelect = agentSettings().getByLabelText(
      "Model",
    ) as HTMLSelectElement;
    expect(agentSettings().getByLabelText("Harness")).toBeDisabled();
    expect(agentSettings().getByLabelText("Team")).toBeDisabled();
    expect(agentSettings().getByLabelText("Assigned Host")).toBeDisabled();
    expect(codexModelSelect).not.toBeDisabled();
    await user.selectOptions(codexModelSelect, "");
    expect(codexModelSelect).not.toBeDisabled();
    expect(
      within(codexModelSelect).getByRole("option", {
        name: "codex-default (Current)",
      }),
    ).toBeInTheDocument();

    await user.click(agentSettings().getByRole("button", { name: "Cancel" }));

    // Switching Harness on an idle agent with a pinned model (`agent_cursor`, pinned to `gpt-5`)
    // disables Model select & Refresh while pending, and Save Config leaves clearing the model to the server.
    await user.click(
      within(agentCard).getByRole("button", { name: "Configure" }),
    );
    const modelSelectBeforeSwitch = agentSettings().getByLabelText(
      "Model",
    ) as HTMLSelectElement;
    const refreshBtnBeforeSwitch = agentSettings().getByRole("button", {
      name: "Refresh",
    });
    expect(modelSelectBeforeSwitch).not.toBeDisabled();
    expect(refreshBtnBeforeSwitch).not.toBeDisabled();

    await user.selectOptions(
      agentSettings().getByLabelText("Harness"),
      "antigravity",
    );
    expect(modelSelectBeforeSwitch).toBeDisabled();
    expect(refreshBtnBeforeSwitch).toBeDisabled();

    await user.click(
      agentSettings().getByRole("button", { name: "Save Config" }),
    );
    await waitFor(() => {
      expect(client.updateAgentConfig).toHaveBeenCalledWith(
        "agent_cursor",
        expect.objectContaining({
          runtime_kind: "antigravity",
          model: undefined,
          clear_model: undefined,
        }),
      );
    });

    // After switching `agent_cursor` to Antigravity (model cleared) and returning `auth_required`
    // with no models, the Model dropdown is disabled with a clear sign-in placeholder and hint
    // pointing to the Harness Authentication section rendered above it.
    vi.mocked(client.listAgentModels).mockResolvedValue({
      agent_id: "agent_cursor",
      runtime_kind: "antigravity",
      host_id: "host_local",
      host_name: "Local Host",
      host_status: "online",
      status: "auth_required",
      models: [],
      allowlist_active: false,
    });
    await user.click(
      within(agentCard).getByRole("button", { name: "Configure" }),
    );
    const blockedModelSelect = (await agentSettings().findByLabelText(
      "Model",
    )) as HTMLSelectElement;
    await waitFor(() => {
      expect(blockedModelSelect).toBeDisabled();
      expect(
        within(blockedModelSelect).getByRole("option", {
          name: "Sign in to load available models…",
        }),
      ).toBeInTheDocument();
    });
    expect(
      agentSettings().getByText(
        /Sign in to this agent's harness above to load available models/i,
      ),
    ).toBeInTheDocument();
  });

  it("preserves pinned model on host-only reassignment while resetting model on harness switch", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();

    vi.mocked(client.listAgentModels).mockResolvedValue({
      agent_id: "agent_cursor",
      runtime_kind: "cursor_cloud",
      host_id: "host_local",
      host_name: "Local Host",
      host_status: "online",
      status: "ok",
      models: [
        {
          id: "claude-4-sonnet",
          display_name: "Claude 4 Sonnet",
          is_default: true,
        },
        {
          id: "gpt-5",
          display_name: "GPT-5",
          is_default: false,
        },
      ],
      allowlist_active: true,
      current_model: "gpt-5",
    });

    // Pin a model on agent_cursor first.
    await client.updateAgentConfig("agent_cursor", {
      availability: "active",
      model: "gpt-5",
    });
    vi.mocked(client.updateAgentConfig).mockClear();

    render(
      <App
        apiClient={client}
        history={createMemoryHistory({ initialEntries: ["/agents"] })}
      />,
    );

    const agentCard = await screen.findByLabelText("Agent CursorCloud Reviewer");
    await user.click(
      within(agentCard).getByRole("button", { name: "Configure" }),
    );

    const modelSelect = (await agentSettings().findByLabelText(
      "Model",
    )) as HTMLSelectElement;
    const refreshBtn = agentSettings().getByRole("button", { name: "Refresh" });
    await waitFor(() => {
      expect(modelSelect.value).toBe("gpt-5");
      expect(modelSelect).not.toBeDisabled();
    });

    // Changing only the Assigned Host keeps Model select & Refresh enabled, shows the host-catalog hint,
    // and does NOT send clear_model: true.
    await user.selectOptions(
      agentSettings().getByLabelText("Assigned Host"),
      "host_remote_1",
    );
    expect(modelSelect).not.toBeDisabled();
    expect(refreshBtn).not.toBeDisabled();
    expect(
      agentSettings().getByText(
        /Listed models reflect Local Host until you save the host change/i,
      ),
    ).toBeInTheDocument();

    await user.click(
      agentSettings().getByRole("button", { name: "Save Config" }),
    );
    await waitFor(() => {
      expect(client.updateAgentConfig).toHaveBeenCalledTimes(1);
    });
    const hostOnlyPayload = vi.mocked(client.updateAgentConfig).mock.calls[0]?.[1];
    expect(hostOnlyPayload?.host_id).toBe("host_remote_1");
    expect(hostOnlyPayload?.runtime_kind).toBeUndefined();
    expect(hostOnlyPayload?.clear_model).toBeUndefined();

    // Changing Harness disables Model select & Refresh and leaves clearing the model to the server.
    vi.mocked(client.updateAgentConfig).mockClear();
    await user.click(
      within(agentCard).getByRole("button", { name: "Configure" }),
    );
    const modelSelectForHarness = (await agentSettings().findByLabelText(
      "Model",
    )) as HTMLSelectElement;
    const refreshBtnForHarness = agentSettings().getByRole("button", {
      name: "Refresh",
    });
    await user.selectOptions(
      agentSettings().getByLabelText("Harness"),
      "codex",
    );
    expect(modelSelectForHarness).toBeDisabled();
    expect(refreshBtnForHarness).toBeDisabled();

    await user.click(
      agentSettings().getByRole("button", { name: "Save Config" }),
    );
    await waitFor(() => {
      expect(client.updateAgentConfig).toHaveBeenCalledWith(
        "agent_cursor",
        expect.objectContaining({
          runtime_kind: "codex",
          model: undefined,
          clear_model: undefined,
        }),
      );
    });
  });

  it("guards Escape dismissal against duplicate cancelAgentAuth requests and closes only SubAgentInspector inside drawer chat", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();

    // 1. Browser OAuth modal: Escape + synchronous cancel triggers cancelAgentAuth at most once.
    let resolveCancel!: (v: ProviderAuthSessionSnapshot) => void;
    vi.mocked(client.cancelAgentAuth).mockImplementation(
      () =>
        new Promise((resolve) => {
          resolveCancel = resolve;
        }),
    );

    render(
      <App
        apiClient={client}
        history={createMemoryHistory({ initialEntries: ["/agents"] })}
      />,
    );

    const agyCard = await screen.findByLabelText("Agent Antigravity Planner");
    await user.click(
      within(agyCard).getByRole("button", { name: "Auth Required" }),
    );
    const authPanel = await agentSettings().findByLabelText(
      "Single-Harness Authentication for Antigravity Planner",
    );
    await user.click(
      within(authPanel).getByRole("button", { name: "Sign In with Browser" }),
    );
    const oauthDialog = await screen.findByRole("dialog", {
      name: "Sign in to Antigravity — Antigravity Planner",
    });
    await within(oauthDialog).findByRole("link", { name: "Open in Browser" });

    fireEvent.keyDown(oauthDialog, { key: "Escape" });
    fireEvent(oauthDialog, new Event("cancel", { cancelable: true }));
    await waitFor(() => {
      expect(client.cancelAgentAuth).toHaveBeenCalledTimes(1);
    });
    await Promise.resolve();
    expect(client.cancelAgentAuth).toHaveBeenCalledTimes(1);

    resolveCancel({
      session_id: "pauth_agent_antigravity_1",
      runtime_kind: "antigravity",
      status: "cancelled",
      needs_code_input: false,
      started_at: "2026-12-20T12:00:00Z",
      updated_at: "2026-12-20T12:00:01Z",
      expires_at: "2026-12-20T12:10:00Z",
    });
    await waitFor(() => {
      expect(
        screen.queryByRole("dialog", {
          name: "Sign in to Antigravity — Antigravity Planner",
        }),
      ).not.toBeInTheDocument();
    });
    await user.click(agentSettings().getByRole("button", { name: "Close" }));

    // 2. Chat drawer + SubAgentInspector: Escape closes only SubAgentInspector, keeping the chat drawer open.
    const originalGetSession = client.getChatSession;
    client.getChatSession = vi.fn(async (sessionId, orgIdArg, signal) => {
      const res = await originalGetSession(sessionId, orgIdArg, signal);
      return {
        ...res,
        sub_agents: [
          {
            id: "sa_drawer_1",
            role: "Drawer Inspector Helper",
            status: "completed" as const,
            summary: "Reviewed diff safely",
            started_at: "2026-12-20T12:00:00Z",
            completed_at: "2026-12-20T12:00:12Z",
          },
        ],
      };
    });

    const codexCard = await screen.findByRole("article", {
      name: "Agent Codex Builder",
    });
    await user.click(within(codexCard).getByRole("button", { name: "Chat" }));

    const drawer = await screen.findByRole("dialog", {
      name: "Chat with Codex Builder",
    });
    const subAgentsToggle = await within(drawer).findByRole("button", {
      name: /Sub-agents \(1\)/i,
    });
    await user.click(subAgentsToggle);
    await user.click(
      within(drawer).getByRole("button", {
        name: /Drawer Inspector Helper/i,
      }),
    );

    const inspector = await screen.findByRole("dialog", {
      name: "Drawer Inspector Helper",
    });
    expect(inspector).toBeInTheDocument();

    // Pressing Escape while SubAgentInspector is open closes only SubAgentInspector.
    await user.keyboard("{Escape}");
    await waitFor(() => {
      expect(
        screen.queryByRole("dialog", { name: "Drawer Inspector Helper" }),
      ).not.toBeInTheDocument();
    });
    expect(
      screen.getByRole("dialog", { name: "Chat with Codex Builder" }),
    ).toBeInTheDocument();

    // Reopen SubAgentInspector and move focus to document.body to confirm window Escape
    // handler in drawer mode still defers to the open modal dialog.
    await user.click(
      within(drawer).getByRole("button", {
        name: /Drawer Inspector Helper/i,
      }),
    );
    await screen.findByRole("dialog", { name: "Drawer Inspector Helper" });
    (document.activeElement as HTMLElement | null)?.blur();
    fireEvent.keyDown(document.body, { key: "Escape" });

    await waitFor(() => {
      expect(
        screen.queryByRole("dialog", { name: "Drawer Inspector Helper" }),
      ).not.toBeInTheDocument();
    });
    expect(
      screen.getByRole("dialog", { name: "Chat with Codex Builder" }),
    ).toBeInTheDocument();

    // Subsequent Escape with no modal over the drawer closes the chat drawer itself.
    await user.keyboard("{Escape}");
    await waitFor(() => {
      expect(
        screen.queryByRole("dialog", { name: "Chat with Codex Builder" }),
      ).not.toBeInTheDocument();
    });
  });

  it("renders structured model capability dropdowns for Cursor, Antigravity, and Codex models and formats CEO role in ALL CAPS", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();

    // Give agent_cursor a lowercase `ceo` role and a persisted fast=true model to verify both
    // ALL CAPS role display and faithful fast=true preservation on open.
    const baseListAgentsAndTeams = client.listAgentsAndTeams;
    client.listAgentsAndTeams = vi.fn(async (orgId, signal) => {
      const res = await baseListAgentsAndTeams(orgId, signal);
      return {
        ...res,
        agents: res.agents.map((a) =>
          a.id === "agent_cursor"
            ? { ...a, role: "ceo", model: "grok-4.6[effort=high,fast=true]" }
            : a,
        ),
      };
    });

    vi.mocked(client.listAgentModels).mockImplementation(async (agentId) => {
      if (agentId === "agent_cursor") {
        return {
          agent_id: agentId,
          runtime_kind: "cursor_cloud",
          host_id: "host_local",
          host_name: "Local Host",
          host_status: "online",
          status: "ok",
          models: [
            {
              id: "grok-4.6[effort=high,fast=true]",
              display_name: "Grok 4.6 (High, Fast)",
              is_default: true,
            },
            {
              id: "grok-4.6[effort=high]",
              display_name: "Grok 4.6 (High)",
              is_default: false,
            },
            {
              id: "grok-4.7[context=500k,fast=true,reasoning_effort=high]",
              display_name: "Grok 4.7 (500k, High, Fast)",
              is_default: false,
            },
            {
              id: "grok-4.7[context=500k,reasoning_effort=high]",
              display_name: "Grok 4.7 (500k, High)",
              is_default: false,
            },
            {
              id: "grok-4.7[context=1m,reasoning_effort=medium]",
              display_name: "Grok 4.7 (1M, Medium)",
              is_default: false,
            },
            {
              id: "auto-smart[optimize_for=balanced]",
              display_name: "Auto Smart [optimize_for=balanced]",
              is_default: false,
            },
            {
              id: "auto-smart[optimize_for=speed]",
              display_name: "Auto Smart [optimize_for=speed]",
              is_default: false,
            },
          ],
          allowlist_active: false,
          current_model: "grok-4.6[effort=high,fast=true]",
        };
      }
      if (agentId === "agent_antigravity") {
        return {
          agent_id: agentId,
          runtime_kind: "antigravity",
          host_id: "host_local",
          host_name: "Local Host",
          host_status: "online",
          status: "ok",
          models: [
            { id: "gemini-4-neon-low", display_name: "Gemini 4 Neon (Low)" },
            {
              id: "gemini-4-neon-medium",
              display_name: "Gemini 4 Neon (Medium)",
            },
            {
              id: "gemini-4-neon-high",
              display_name: "Gemini 4 Neon (High)",
              is_default: true,
            },
            {
              id: "gemini-4-neon-xhigh",
              display_name: "Gemini 4 Neon (XHigh)",
            },
          ],
          allowlist_active: false,
        };
      }
      return {
        agent_id: agentId,
        runtime_kind: "codex",
        host_id: "host_local",
        host_name: "Local Host",
        host_status: "online",
        status: "ok",
        models: [
          {
            id: "gpt-6.3-astra",
            display_name: "GPT-6.3 Astra",
            is_default: true,
          },
        ],
        allowlist_active: false,
      };
    });

    const history = createMemoryHistory({ initialEntries: ["/agents"] });
    render(<App apiClient={client} history={history} />);

    // 1. CEO role renders in ALL CAPS on the roster card while keeping stored value intact.
    const cursorCard = await screen.findByLabelText("Agent CursorCloud Reviewer");
    expect(within(cursorCard).getByText("CEO")).toBeInTheDocument();

    await user.click(
      within(cursorCard).getByRole("button", { name: "Configure" }),
    );
    const roleSelect = agentSettings().getByLabelText(
      "Role",
    ) as HTMLSelectElement;
    expect(roleSelect.value).toBe("ceo");
    expect(
      within(roleSelect).getByRole("option", { name: "CEO" }),
    ).toBeInTheDocument();

    // 2. Persisted fast=true Cursor Grok model reflects Fast Mode = On when opened.
    const modelSelect = (await agentSettings().findByLabelText(
      "Model",
    )) as HTMLSelectElement;
    const effortSelect = agentSettings().getByLabelText(
      "Effort Level",
    ) as HTMLSelectElement;
    const contextSelect = agentSettings().getByLabelText(
      "Context Window",
    ) as HTMLSelectElement;
    const fastSelect = agentSettings().getByLabelText(
      "Fast Mode",
    ) as HTMLSelectElement;

    await waitFor(() => {
      expect(modelSelect.value).toBe("grok-4.6");
      expect(effortSelect.value).toBe("high");
      expect(fastSelect.value).toBe("true");
    });
    expect(contextSelect).toBeDisabled();

    // 3. Switching to Grok 4.7 defaults Fast Mode to Off (false) rather than fast=true!
    await user.selectOptions(modelSelect, "grok-4.7");
    expect(fastSelect).not.toBeDisabled();
    expect(fastSelect.value).toBe("false");
    expect(contextSelect).not.toBeDisabled();
    expect(contextSelect.value).toBe("1m");
    expect(effortSelect.value).toBe("medium");

    // Changing Context Window to 500k and toggling Fast Mode On resolves to the exact variant ID.
    await user.selectOptions(contextSelect, "500k");
    expect(effortSelect.value).toBe("high");
    expect(fastSelect.value).toBe("false");
    await user.selectOptions(fastSelect, "true");
    expect(fastSelect.value).toBe("true");

    // Switching to auto-smart exposes the extra "Optimize For" dropdown.
    await user.selectOptions(modelSelect, "auto-smart");
    const optimizeSelect = agentSettings().getByLabelText(
      "Optimize For",
    ) as HTMLSelectElement;
    expect(optimizeSelect.value).toBe("balanced");
    await user.selectOptions(optimizeSelect, "speed");

    // Switch back to Grok 4.7 -> defaults Fast Mode to Off -> toggle On -> Save Config.
    await user.selectOptions(modelSelect, "grok-4.7");
    expect(fastSelect.value).toBe("false");
    await user.selectOptions(contextSelect, "500k");
    await user.selectOptions(fastSelect, "true");
    await user.click(
      agentSettings().getByRole("button", { name: "Save Config" }),
    );
    await waitFor(() => {
      expect(client.updateAgentConfig).toHaveBeenCalledWith(
        "agent_cursor",
        expect.objectContaining({
          model: "grok-4.7[context=500k,fast=true,reasoning_effort=high]",
        }),
      );
    });

    // 4. Antigravity effort-suffixed models group into one base model with Effort Level enabled
    // and Context Window + Fast Mode disabled.
    vi.mocked(client.updateAgentConfig).mockClear();
    const agCard = await screen.findByLabelText("Agent Antigravity Planner");
    await user.click(within(agCard).getByRole("button", { name: "Configure" }));
    const agModelSelect = (await agentSettings().findByLabelText(
      "Model",
    )) as HTMLSelectElement;
    await waitFor(() => {
      expect(
        within(agModelSelect).getByRole("option", {
          name: "Gemini 4 Neon (default)",
        }),
      ).toBeInTheDocument();
    });
    await user.selectOptions(agModelSelect, "gemini-4-neon");
    const agEffort = agentSettings().getByLabelText(
      "Effort Level",
    ) as HTMLSelectElement;
    expect(agEffort).not.toBeDisabled();
    expect(agEffort.value).toBe("high");
    expect(agentSettings().getByLabelText("Context Window")).toBeDisabled();
    expect(agentSettings().getByLabelText("Fast Mode")).toBeDisabled();
    await user.selectOptions(agEffort, "xhigh");
    await user.click(
      agentSettings().getByRole("button", { name: "Save Config" }),
    );
    await waitFor(() => {
      expect(client.updateAgentConfig).toHaveBeenCalledWith(
        "agent_antigravity",
        expect.objectContaining({ model: "gemini-4-neon-xhigh" }),
      );
    });

    // 5. Codex flat model keeps all 3 capability dropdowns disabled, and Role dropdown
    // deduplicates case-only mismatches ("engineer" vs "Engineer").
    const codexCard = await screen.findByLabelText("Agent Codex Builder");
    await user.click(
      within(codexCard).getByRole("button", { name: "Configure" }),
    );
    const codexRoleSelect = agentSettings().getByLabelText(
      "Role",
    ) as HTMLSelectElement;
    const engineerRoleOptions = within(codexRoleSelect).getAllByRole("option", {
      name: "Engineer",
    });
    expect(engineerRoleOptions).toHaveLength(1);
    const codexModelSelect = (await agentSettings().findByLabelText(
      "Model",
    )) as HTMLSelectElement;
    await waitFor(() => {
      expect(
        within(codexModelSelect).getByRole("option", {
          name: "GPT-6.3 Astra (default)",
        }),
      ).toBeInTheDocument();
    });
    await user.selectOptions(codexModelSelect, "gpt-6.3-astra");
    expect(agentSettings().getByLabelText("Effort Level")).toBeDisabled();
    expect(agentSettings().getByLabelText("Context Window")).toBeDisabled();
    expect(agentSettings().getByLabelText("Fast Mode")).toBeDisabled();
  });

  it("renders backend-discovered model.options for Cursor and Codex and serializes parameterized model IDs on save", async () => {
    const user = userEvent.setup();
    const { client } = createMockClient();

    const baseListAgentsAndTeams = client.listAgentsAndTeams;
    client.listAgentsAndTeams = vi.fn(async (orgId, signal) => {
      const res = await baseListAgentsAndTeams(orgId, signal);
      return {
        ...res,
        agents: res.agents.map((a) => {
          if (a.id === "agent_cursor") {
            return { ...a, model: "grok-4.6[effort=high,fast=true]" };
          }
          if (a.id === "agent_codex") {
            return { ...a, model: "gpt-6.3-astra" };
          }
          return a;
        }),
      };
    });

    vi.mocked(client.listAgentModels).mockImplementation(async (agentId) => {
      if (agentId === "agent_cursor") {
        return {
          agent_id: agentId,
          runtime_kind: "cursor_cloud",
          host_id: "host_local",
          host_name: "Local Host",
          host_status: "online",
          status: "ok",
          models: [
            {
              id: "grok-4.6",
              display_name: "Grok 4.6",
              is_default: false,
              options: [
                {
                  id: "effort",
                  name: "Effort",
                  category: "thought_level",
                  default_value: "medium",
                  values: [
                    { value: "low", label: "Low" },
                    { value: "medium", label: "Medium" },
                    { value: "high", label: "High" },
                    { value: "xhigh", label: "Extra High" },
                  ],
                },
                {
                  id: "fast",
                  name: "Fast",
                  category: "model_config",
                  default_value: "true",
                  values: [
                    { value: "false", label: "Off" },
                    { value: "true", label: "Fast" },
                  ],
                },
              ],
            },
            {
              id: "grok-4.7",
              display_name: "Grok 4.7",
              is_default: false,
              options: [
                {
                  id: "context",
                  name: "Context",
                  category: "model_config",
                  default_value: "256k",
                  values: [
                    { value: "256k", label: "256K" },
                    { value: "500k", label: "500K" },
                  ],
                },
                {
                  id: "reasoning_effort",
                  name: "Effort",
                  category: "thought_level",
                  default_value: "high",
                  values: [
                    { value: "low", label: "Low" },
                    { value: "high", label: "High" },
                    { value: "xhigh", label: "Extra High" },
                  ],
                },
                {
                  id: "fast",
                  name: "Fast",
                  category: "model_config",
                  default_value: "true",
                  values: [
                    { value: "false", label: "Off" },
                    { value: "true", label: "Fast" },
                  ],
                },
              ],
            },
          ],
          allowlist_active: false,
          current_model: "grok-4.6[effort=high,fast=true]",
        };
      }
      return {
        agent_id: agentId,
        runtime_kind: "codex",
        host_id: "host_local",
        host_name: "Local Host",
        host_status: "online",
        status: "ok",
        models: [
          {
            id: "gpt-6.3-astra",
            display_name: "GPT-6.3 Astra",
            is_default: true,
            options: [
              {
                id: "effort",
                name: "Effort",
                category: "thought_level",
                default_value: "medium",
                values: [
                  { value: "low", label: "Low" },
                  { value: "medium", label: "Medium" },
                  { value: "high", label: "High" },
                  { value: "xhigh", label: "Extra High" },
                ],
              },
              {
                id: "fast",
                name: "Fast Mode",
                category: "fast_mode",
                default_value: "false",
                values: [
                  { value: "false", label: "Off" },
                  { value: "true", label: "Fast" },
                ],
              },
            ],
          },
        ],
        allowlist_active: false,
        current_model: "gpt-6.3-astra",
      };
    });

    const history = createMemoryHistory({ initialEntries: ["/agents"] });
    render(<App apiClient={client} history={history} />);

    // 1. Cursor agent hydrates persisted grok-4.6[effort=high,fast=true] faithfully on open.
    const cursorCard = await screen.findByLabelText("Agent CursorCloud Reviewer");
    await user.click(
      within(cursorCard).getByRole("button", { name: "Configure" }),
    );
    const modelSelect = (await agentSettings().findByLabelText(
      "Model",
    )) as HTMLSelectElement;
    const effortSelect = agentSettings().getByLabelText(
      "Effort Level",
    ) as HTMLSelectElement;
    const contextSelect = agentSettings().getByLabelText(
      "Context Window",
    ) as HTMLSelectElement;
    const fastSelect = agentSettings().getByLabelText(
      "Fast Mode",
    ) as HTMLSelectElement;

    await waitFor(() => {
      expect(modelSelect.value).toBe("grok-4.6");
      expect(effortSelect.value).toBe("high");
      expect(fastSelect.value).toBe("true");
    });

    // Switching to Grok 4.7 forces Fast Mode to Off even though backend default_value is "true".
    await user.selectOptions(modelSelect, "grok-4.7");
    expect(contextSelect.value).toBe("256k");
    expect(effortSelect.value).toBe("high");
    expect(fastSelect.value).toBe("false");
    await user.selectOptions(contextSelect, "500k");
    await user.selectOptions(effortSelect, "xhigh");
    await user.click(
      agentSettings().getByRole("button", { name: "Save Config" }),
    );
    await waitFor(() => {
      expect(client.updateAgentConfig).toHaveBeenCalledWith(
        "agent_cursor",
        expect.objectContaining({
          model: "grok-4.7[context=500k,reasoning_effort=xhigh,fast=false]",
        }),
      );
    });

    // 2. Codex agent hydrates plain "gpt-6.3-astra" and saves effort + fast params cleanly.
    vi.mocked(client.updateAgentConfig).mockClear();
    const codexCard = await screen.findByLabelText("Agent Codex Builder");
    await user.click(
      within(codexCard).getByRole("button", { name: "Configure" }),
    );
    const codexModelSelect = (await agentSettings().findByLabelText(
      "Model",
    )) as HTMLSelectElement;
    const codexEffort = agentSettings().getByLabelText(
      "Effort Level",
    ) as HTMLSelectElement;
    const codexFast = agentSettings().getByLabelText(
      "Fast Mode",
    ) as HTMLSelectElement;

    await waitFor(() => {
      expect(codexModelSelect.value).toBe("gpt-6.3-astra");
      expect(codexEffort.value).toBe("medium");
      expect(codexFast.value).toBe("false");
    });
    expect(agentSettings().getByLabelText("Context Window")).toBeDisabled();

    await user.selectOptions(codexEffort, "xhigh");
    await user.selectOptions(codexFast, "true");
    await user.click(
      agentSettings().getByRole("button", { name: "Save Config" }),
    );
    await waitFor(() => {
      expect(client.updateAgentConfig).toHaveBeenCalledWith(
        "agent_codex",
        expect.objectContaining({
          model: "gpt-6.3-astra[effort=xhigh,fast=true]",
        }),
      );
    });
  });

  it("deep-links /inbox?card=<id> to the requested pending or resolved decision card", async () => {
    const { client } = createMockClient();
    const baseCards = (await client.listInbox({ status: "all" })).cards;
    const secondCard: InboxCardItem = {
      ...baseCards[0]!,
      id: "card_inbox_2",
      title: "Approve staging deployment window",
      status: "pending",
      comms_room_id: "room_escalated_2",
    };
    const resolvedCard: InboxCardItem = {
      ...baseCards[0]!,
      id: "card_inbox_resolved",
      title: "Historical resolved escalation",
      status: "resolved",
      resolution: {
        action: "accept",
        summary: "Approved by owner",
        resolved_by: "Owner",
        resolved_at: "2026-12-27T17:00:00Z",
      },
    };
    const allCards = [...baseCards, secondCard, resolvedCard];
    vi.mocked(client.listInbox).mockImplementation(async (params) => {
      const status = params?.status ?? "pending";
      const filtered = allCards.filter((c) => {
        if (status !== "all" && c.status !== status) return false;
        if (params?.kind && c.kind !== params.kind) return false;
        return true;
      });
      return {
        org_id: "org_demo",
        cards: filtered,
        total: filtered.length,
        pending_count: allCards.filter((c) => c.status === "pending").length,
        resolved_count: allCards.filter((c) => c.status === "resolved").length,
      };
    });

    // Pending card deep-link selects card_inbox_2 instead of defaulting to card_inbox_1
    const pendingHistory = createMemoryHistory({
      initialEntries: ["/inbox?card=card_inbox_2"],
    });
    const firstRender = render(
      <App apiClient={client} history={pendingHistory} />,
    );
    expect(
      await screen.findByRole("region", {
        name: "Decision Card: Approve staging deployment window",
      }),
    ).toBeInTheDocument();
    firstRender.unmount();

    // Resolved card deep-link switches filter to All and selects the resolved card
    const resolvedHistory = createMemoryHistory({
      initialEntries: ["/inbox?card=card_inbox_resolved"],
    });
    render(<App apiClient={client} history={resolvedHistory} />);
    expect(
      await screen.findByRole("region", {
        name: "Decision Card: Historical resolved escalation",
      }),
    ).toBeInTheDocument();
  });
});
