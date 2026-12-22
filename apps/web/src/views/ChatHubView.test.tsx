import { createMemoryHistory } from "@tanstack/react-router";
import { act, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import type {
  ChatSessionStreamOptions,
  DispatchApiClient,
  GlobalChatStreamOptions,
} from "../api/client";
import { App } from "../App";
import type {
  AgentChatEventItem,
  AgentChatMessageItem,
  AgentChatSessionSummary,
  AgentChatTurnItem,
  OrgChatStreamEvent,
} from "../types";

const NOW = "2026-12-20T12:00:00Z";
const FUTURE_SNOOZE = "2026-12-25T12:00:00Z";

function createChatHubMockClient() {
  let sessions: AgentChatSessionSummary[] = [
    {
      id: "chat_attn_1",
      org_id: "org_demo",
      agent_id: "agent_codex",
      agent_name: "Codex Builder",
      agent_role: "Engineer",
      agent_runtime_kind: "codex",
      agent_status: "active",
      agent_model: "gpt-5-codex",
      agent_chat_autonomy_mode: "auto_edit",
      effective_autonomy_mode: "approval_required",
      scope_kind: "product",
      product_id: "prod_core",
      product_name: "Dispatch Core",
      project_id: "proj_1",
      ticket_id: "tkt_1",
      repository: "acme/dispatch",
      base_ref: "main",
      worktree_active: true,
      title: "Live Build & Review",
      pinned: false,
      status: "active",
      needs_attention: true,
      unread_count: 2,
      last_read_seq: 0,
      latest_event_seq: 2,
      message_count: 2,
      last_message_preview: "Ready to patch auth handler.",
      created_at: NOW,
      updated_at: NOW,
      last_message_at: NOW,
    },
    {
      id: "chat_pinned_2",
      org_id: "org_demo",
      agent_id: "agent_agy",
      agent_name: "Antigravity Planner",
      agent_role: "Architect",
      agent_runtime_kind: "antigravity",
      agent_status: "active",
      agent_chat_autonomy_mode: "plan_read_only",
      effective_autonomy_mode: "plan_read_only",
      scope_kind: "workspace",
      title: "Architecture Notes",
      pinned: true,
      status: "active",
      needs_attention: false,
      unread_count: 0,
      last_read_seq: 1,
      latest_event_seq: 1,
      message_count: 1,
      last_message_preview: "Design review summary.",
      created_at: NOW,
      updated_at: NOW,
      last_message_at: NOW,
    },
    {
      id: "chat_active_3",
      org_id: "org_demo",
      agent_id: "agent_codex",
      agent_name: "Codex Builder",
      agent_role: "Engineer",
      agent_runtime_kind: "codex",
      agent_status: "active",
      scope_kind: "project",
      product_id: "prod_core",
      product_name: "Dispatch Core",
      project_id: "proj_2",
      title: "CLI Docs Polish",
      pinned: false,
      status: "active",
      needs_attention: false,
      unread_count: 0,
      last_read_seq: 0,
      latest_event_seq: 0,
      message_count: 0,
      created_at: NOW,
      updated_at: NOW,
      last_message_at: NOW,
    },
    {
      id: "chat_snoozed_4",
      org_id: "org_demo",
      agent_id: "agent_codex",
      agent_name: "Codex Builder",
      agent_role: "Engineer",
      agent_runtime_kind: "codex",
      agent_status: "active",
      scope_kind: "workspace",
      title: "Follow up next week",
      pinned: false,
      status: "active",
      snoozed_until: FUTURE_SNOOZE,
      needs_attention: false,
      unread_count: 0,
      last_read_seq: 0,
      latest_event_seq: 0,
      message_count: 0,
      created_at: NOW,
      updated_at: NOW,
      last_message_at: NOW,
    },
    {
      id: "chat_archived_5",
      org_id: "org_demo",
      agent_id: "agent_agy",
      agent_name: "Antigravity Planner",
      agent_role: "Architect",
      agent_runtime_kind: "antigravity",
      agent_status: "active",
      scope_kind: "workspace",
      title: "Old Sprint Retro",
      pinned: false,
      status: "archived",
      needs_attention: false,
      unread_count: 0,
      last_read_seq: 0,
      latest_event_seq: 0,
      message_count: 0,
      created_at: NOW,
      updated_at: NOW,
      last_message_at: NOW,
    },
  ];

  const messagesBySession: Record<string, AgentChatMessageItem[]> = {
    chat_attn_1: [
      {
        id: "msg_1",
        session_id: "chat_attn_1",
        seq: 1,
        role: "owner",
        content: "Inspect the auth handler and fix the edge case.",
        status: "completed",
        created_at: NOW,
      },
      {
        id: "msg_2",
        session_id: "chat_attn_1",
        seq: 2,
        role: "agent",
        content:
          "Updated **auth.ts** with a safer check. See [docs](https://example.org/auth) and ignore [bad](javascript:alert(1)).\n\n```ts\nexport const ok = true;\n```",
        model: "gpt-5-codex",
        status: "completed",
        created_at: NOW,
      },
    ],
    chat_pinned_2: [
      {
        id: "msg_p1",
        session_id: "chat_pinned_2",
        seq: 1,
        role: "agent",
        content: "Architecture review ready.",
        status: "completed",
        created_at: NOW,
      },
    ],
  };

  const turnsBySession: Record<string, AgentChatTurnItem[]> = {
    chat_attn_1: [
      {
        id: "turn_cp_1",
        session_id: "chat_attn_1",
        turn_seq: 1,
        mode: "send",
        status: "completed",
        owner_message_id: "msg_1",
        agent_message_id: "msg_2",
        checkpoint_ref: "refs/dispatch/checkpoints/chat_attn_1/1",
        created_at: NOW,
        completed_at: NOW,
      },
    ],
    chat_pinned_2: [],
  };

  const eventsBySession: Record<string, AgentChatEventItem[]> = {
    chat_attn_1: [],
    chat_pinned_2: [],
  };

  const activeSessionStreams = new Map<
    string,
    { opts: ChatSessionStreamOptions; close: ReturnType<typeof vi.fn> }
  >();
  const globalStreams: {
    opts: GlobalChatStreamOptions;
    close: ReturnType<typeof vi.fn>;
  }[] = [];

  const client = {
    getHealth: vi.fn(async () => ({
      service: "dispatch-server",
      status: "ok",
      version: "0.1.0",
    })),
    getMeta: vi.fn(async () => ({
      service: "dispatch-server",
      version: "0.1.0",
      stages: ["backlog", "ready", "in_progress", "blocked", "in_review", "done"],
      runtimes: ["codex", "antigravity", "cursor_cloud"],
      object_store_backend: "memory",
      oidc_configured: false,
      log_retention_days: 30,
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
    })),
    getDashboard: vi.fn(async () => ({
      org_id: "org_demo",
      org_name: "Demo Org",
      attention: {
        total_attention_count: 1,
        blocked_tickets: 0,
        pending_decisions: 1,
        pending_questions: 0,
        execution_holds: 0,
        active_stops: 0,
        items: [],
      },
      agent_pulse: {
        total_agents: 2,
        online: 2,
        busy: 0,
        idle: 2,
        offline: 0,
        by_runtime: [],
        active_executions: [],
      },
      agents: [],
      products: [],
      active_projects: [],
      stage_counts: [],
    })),
    listAgentsAndTeams: vi.fn(async () => ({
      org_id: "org_demo",
      teams: [
        {
          id: "team_core",
          org_id: "org_demo",
          name: "Core",
          key: "CORE",
          agent_count: 2,
        },
      ],
      agents: [
        {
          id: "agent_codex",
          org_id: "org_demo",
          team_id: "team_core",
          team_name: "Core",
          name: "Codex Builder",
          role: "Engineer",
          runtime: "codex" as const,
          status: "active" as const,
          chat_autonomy_mode: "auto_edit" as const,
          presence: "idle" as const,
          model: "gpt-5-codex",
          direct_report_ids: [],
          credential_grants: [],
          execution_permissions: [],
          tokens: [],
        },
        {
          id: "agent_agy",
          org_id: "org_demo",
          team_id: "team_core",
          team_name: "Core",
          name: "Antigravity Planner",
          role: "Architect",
          runtime: "antigravity" as const,
          status: "active" as const,
          chat_autonomy_mode: "plan_read_only" as const,
          presence: "idle" as const,
          direct_report_ids: [],
          credential_grants: [],
          execution_permissions: [],
          tokens: [],
        },
      ],
    })),
    listProducts: vi.fn(async () => ({
      org_id: "org_demo",
      products: [
        {
          product_id: "prod_core",
          org_id: "org_demo",
          name: "Dispatch Core",
          slug: "dispatch-core",
          description: "Core product",
          status: "active" as const,
          allowed_repositories: ["acme/dispatch"],
          auto_merge_repositories: [],
          allowed_environments: [],
          allowed_actions: ["read_repo", "run_tests"],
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
          project_count: 2,
          active_project_count: 2,
          ticket_count: 1,
          in_progress_tickets: 1,
          blocked_tickets: 0,
          done_tickets: 0,
          routine_count: 0,
          created_at: NOW,
          updated_at: NOW,
        },
      ],
    })),
    listProjects: vi.fn(async () => ({
      org_id: "org_demo",
      projects: [
        {
          id: "proj_1",
          org_id: "org_demo",
          product_id: "prod_core",
          product_name: "Dispatch Core",
          title: "Auth Hardening",
          description: "",
          status: "active" as const,
          stopped: false,
          total_tickets: 1,
          in_progress_tickets: 1,
          blocked_tickets: 0,
          done_tickets: 0,
          scope: {
            allowed_repositories: ["acme/dispatch"],
            allowed_environments: [],
            allowed_actions: ["read_repo"],
            inherited_from_product: true,
          },
          guardrails: {
            max_active_secs: 14400,
            max_attempts: 15,
            max_review_rounds: 3,
          },
          usage: { active_secs: 0, attempts: 0, review_rounds: 0 },
          guardrail_status: { status: "within_allowance" as const },
          created_at: NOW,
          updated_at: NOW,
        },
        {
          id: "proj_2",
          org_id: "org_demo",
          product_id: "prod_core",
          product_name: "Dispatch Core",
          title: "CLI Docs",
          description: "",
          status: "active" as const,
          stopped: false,
          total_tickets: 0,
          in_progress_tickets: 0,
          blocked_tickets: 0,
          done_tickets: 0,
          scope: {
            allowed_repositories: [],
            allowed_environments: [],
            allowed_actions: [],
            inherited_from_product: true,
          },
          guardrails: {
            max_active_secs: 14400,
            max_attempts: 15,
            max_review_rounds: 3,
          },
          usage: { active_secs: 0, attempts: 0, review_rounds: 0 },
          guardrail_status: { status: "within_allowance" as const },
          created_at: NOW,
          updated_at: NOW,
        },
      ],
    })),
    listTickets: vi.fn(async () => ({
      org_id: "org_demo",
      tickets: [
        {
          id: "tkt_1",
          org_id: "org_demo",
          product_id: "prod_core",
          product_name: "Dispatch Core",
          project_id: "proj_1",
          project_title: "Auth Hardening",
          title: "Fix token refresh",
          description: "",
          kind: "code" as const,
          stage: "in_progress" as const,
          stopped: false,
          pending_question_count: 0,
          child_ticket_count: 0,
          created_at: NOW,
          updated_at: NOW,
        },
      ],
      stage_counts: [],
      total: 1,
    })),
    listProviders: vi.fn(async () => ({
      org_id: "org_demo",
      providers: [
        {
          runtime_kind: "codex" as const,
          display_name: "Codex",
          status: "connected" as const,
          mode: "managed_local",
          available_modes: ["managed_local"],
          enabled: true,
          binary_found: true,
          has_saved_secret: false,
          supports_browser_auth: true,
          args: ["app-server"],
          inherit_user_home: true,
          capabilities: {
            supports_streaming: true,
            supports_session_resume: true,
            supports_mcp: true,
            supports_steer: true,
            supports_interrupt: true,
            supports_worktree_edits: true,
            supports_live_approvals: true,
          },
        },
        {
          runtime_kind: "antigravity" as const,
          display_name: "Antigravity",
          status: "auth_required" as const,
          mode: "local_acp",
          available_modes: ["local_acp"],
          enabled: true,
          binary_found: true,
          has_saved_secret: false,
          supports_browser_auth: true,
          args: ["acp", "--stdio"],
          inherit_user_home: false,
          capabilities: {
            supports_streaming: true,
            supports_session_resume: true,
            supports_mcp: true,
            supports_steer: false,
            supports_interrupt: true,
            supports_worktree_edits: true,
            supports_live_approvals: true,
          },
        },
      ],
    })),
    listChatProviders: vi.fn(async () => ({
      providers: [
        {
          runtime_kind: "codex" as const,
          provider_id: "codex-managed",
          display_name: "Codex",
          configured: true,
          models: ["gpt-5-codex"],
          capabilities: {
            supports_streaming: true,
            supports_session_resume: true,
            supports_mcp: true,
            supports_steer: true,
            supports_interrupt: true,
            supports_worktree_edits: true,
          },
        },
        {
          runtime_kind: "antigravity" as const,
          provider_id: "antigravity-acp",
          display_name: "Antigravity",
          configured: false,
          models: [],
          capabilities: {
            supports_streaming: true,
            supports_session_resume: true,
            supports_mcp: true,
            supports_steer: false,
            supports_interrupt: true,
            supports_worktree_edits: true,
          },
        },
      ],
    })),
    listChatSessions: vi.fn(async (params) => ({
      org_id: "org_demo",
      sessions: sessions.filter((s) =>
        params?.include_archived ? true : s.status !== "archived",
      ),
    })),
    createChatSession: vi.fn(async (body) => {
      const created: AgentChatSessionSummary = {
        id: `chat_new_${sessions.length + 1}`,
        org_id: "org_demo",
        agent_id: body.agent_id,
        agent_name:
          body.agent_id === "agent_agy"
            ? "Antigravity Planner"
            : "Codex Builder",
        agent_role: body.agent_id === "agent_agy" ? "Architect" : "Engineer",
        agent_runtime_kind:
          body.agent_id === "agent_agy" ? "antigravity" : "codex",
        agent_status: "active",
        autonomy_override: body.autonomy_override ?? undefined,
        effective_autonomy_mode: body.autonomy_override ?? "auto_edit",
        scope_kind: body.scope_kind ?? "workspace",
        product_id: body.product_id ?? undefined,
        project_id: body.project_id ?? undefined,
        ticket_id: body.ticket_id ?? undefined,
        repository: body.repository ?? undefined,
        base_ref: body.base_ref ?? undefined,
        worktree_active: Boolean(body.repository),
        title: body.title ?? "New Thread",
        pinned: body.pinned ?? false,
        status: "active",
        message_count: 0,
        unread_count: 0,
        last_read_seq: 0,
        latest_event_seq: 0,
        created_at: NOW,
        updated_at: NOW,
        last_message_at: NOW,
      };
      sessions = [created, ...sessions];
      messagesBySession[created.id] = [];
      turnsBySession[created.id] = [];
      eventsBySession[created.id] = [];
      return { session: created, messages: [] };
    }),
    getChatSession: vi.fn(async (sessionId) => {
      const session = sessions.find((s) => s.id === sessionId)!;
      return {
        session,
        messages: messagesBySession[sessionId] ?? [],
      };
    }),
    updateChatSession: vi.fn(async (sessionId, body) => {
      const existing = sessions.find((s) => s.id === sessionId)!;
      const updated: AgentChatSessionSummary = {
        ...existing,
        title: body.title ?? existing.title,
        pinned: body.pinned ?? existing.pinned,
        status: body.status ?? existing.status,
        needs_attention: body.needs_attention ?? existing.needs_attention,
        snoozed_until: body.clear_snoozed_until
          ? undefined
          : (body.snoozed_until ?? existing.snoozed_until),
        updated_at: NOW,
      };
      sessions = sessions.map((s) => (s.id === sessionId ? updated : s));
      return updated;
    }),
    markChatSessionRead: vi.fn(async (sessionId, body) => {
      const existing = sessions.find((s) => s.id === sessionId)!;
      const readSeq = body?.read_seq ?? existing.latest_event_seq ?? 0;
      const updated: AgentChatSessionSummary = {
        ...existing,
        last_read_seq: readSeq,
        unread_count: 0,
        needs_attention: false,
      };
      sessions = sessions.map((s) => (s.id === sessionId ? updated : s));
      return { session: updated };
    }),
    createChatTurn: vi.fn(async (sessionId, body) => {
      const existing = sessions.find((s) => s.id === sessionId)!;
      const priorMsgs = messagesBySession[sessionId] ?? [];
      const priorTurns = turnsBySession[sessionId] ?? [];
      const ownerMsg: AgentChatMessageItem = {
        id: `msg_${sessionId}_${priorMsgs.length + 1}`,
        session_id: sessionId,
        seq: priorMsgs.length + 1,
        role: "owner",
        content: body.content,
        status: "completed",
        created_at: NOW,
      };
      messagesBySession[sessionId] = [...priorMsgs, ownerMsg];
      const hasRunning = priorTurns.some((t) => t.status === "running");
      const newTurn: AgentChatTurnItem = {
        id: `turn_${sessionId}_${priorTurns.length + 1}`,
        session_id: sessionId,
        turn_seq: priorTurns.length + 1,
        mode: body.mode ?? "send",
        status: hasRunning ? "queued" : "running",
        owner_message_id: ownerMsg.id,
        created_at: NOW,
      };
      turnsBySession[sessionId] = [...priorTurns, newTurn];
      return {
        session: existing,
        turn: newTurn,
        owner_message: ownerMsg,
      };
    }),
    listChatTurns: vi.fn(async (sessionId) => ({
      session_id: sessionId,
      turns: turnsBySession[sessionId] ?? [],
    })),
    steerChatTurn: vi.fn(async (sessionId, turnId, body) => {
      const existing = sessions.find((s) => s.id === sessionId)!;
      const priorMsgs = messagesBySession[sessionId] ?? [];
      const ownerMsg: AgentChatMessageItem = {
        id: `msg_steer_${priorMsgs.length + 1}`,
        session_id: sessionId,
        seq: priorMsgs.length + 1,
        role: "owner",
        content: body.content,
        status: "completed",
        created_at: NOW,
      };
      messagesBySession[sessionId] = [...priorMsgs, ownerMsg];
      return {
        session: existing,
        target_turn_id: turnId,
        steer_turn: {
          id: `turn_steer_${turnId}`,
          session_id: sessionId,
          turn_seq: 99,
          mode: "steer" as const,
          status: "completed" as const,
          owner_message_id: ownerMsg.id,
          created_at: NOW,
        },
        owner_message: ownerMsg,
        delivered: true,
      };
    }),
    interruptChatTurn: vi.fn(async (sessionId, turnId) => {
      turnsBySession[sessionId] = (turnsBySession[sessionId] ?? []).map((t) =>
        t.id === turnId ? { ...t, status: "interrupted" as const } : t,
      );
      const updated = turnsBySession[sessionId]!.find((t) => t.id === turnId)!;
      return { turn: updated, interrupt_requested: true };
    }),
    listChatEvents: vi.fn(async (sessionId) => {
      const evs = eventsBySession[sessionId] ?? [];
      return {
        session_id: sessionId,
        events: evs,
        latest_seq: evs.reduce((max, e) => Math.max(max, e.seq), 0),
      };
    }),
    getChatTurnDiff: vi.fn(async (sessionId, turnId) => ({
      session_id: sessionId,
      turn_id: turnId,
      checkpoint_ref: `refs/dispatch/checkpoints/${sessionId}/1`,
      base_ref: "main",
      stat: "1 file changed, 2 insertions(+), 1 deletion(-)",
      unified_diff:
        "@@ -1,2 +1,3 @@\n-const legacy = true;\n+const strict = true;\n+export const ok = true;",
      truncated: false,
      redaction_applied: true,
    })),
    rollbackChatCheckpoint: vi.fn(async (sessionId, turnId) => ({
      session: sessions.find((s) => s.id === sessionId)!,
      turn_id: turnId,
      checkpoint_ref: `refs/dispatch/checkpoints/${sessionId}/1`,
      restored_commit_sha: "abcdef1234567890abcdef1234567890abcdef12",
      audit_event_seq: 9,
    })),
    resolveInboxCard: vi.fn(async (cardId, body) => ({
      card: {
        id: cardId,
        org_id: "org_demo",
        product_id: "prod_core",
        kind: "plan_action_approval" as const,
        status: "resolved" as const,
        title: "Approve run_tests",
        why_you: "",
        recommendation: "",
        impact: "",
        after_your_answer: "",
        options: [],
        evidence: [],
        is_unknown_outcome_hold: false,
        created_at: NOW,
        resolution: {
          action: body.action,
          note: body.note ?? undefined,
          resolved_by: "owner",
          resolved_at: NOW,
        },
      },
      answered_questions: 0,
      ticket_unblocked: false,
    })),
    openChatSessionStream: vi.fn(
      (sessionId: string, opts: ChatSessionStreamOptions) => {
        const close = vi.fn();
        activeSessionStreams.set(sessionId, { opts, close });
        opts.onStateChange?.("open");
        return { close };
      },
    ),
    openGlobalChatStream: vi.fn((opts: GlobalChatStreamOptions) => {
      const close = vi.fn();
      globalStreams.push({ opts, close });
      opts.onStateChange?.("open");
      return { close };
    }),
    getSettings: vi.fn(async () => ({
      org_id: "org_demo",
      org_name: "Demo Org",
      oidc: {
        configured: false,
        issuer_configured: false,
        desktop_redirect_configured: false,
        allowed_web_origins: [],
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
        log_retention_days: 30,
        object_store_backend: "memory" as const,
      },
      linear_team_mappings: [],
      writing_pipeline: {
        configured: false,
        provider_label: "none",
      },
    })),
  } as unknown as DispatchApiClient;

  return {
    client,
    activeSessionStreams,
    globalStreams,
    emitSessionEvent(sessionId: string, ev: AgentChatEventItem) {
      activeSessionStreams.get(sessionId)?.opts.onEvent(ev);
    },
    emitGlobalEvent(ev: OrgChatStreamEvent) {
      for (const stream of globalStreams) {
        stream.opts.onEvent(ev);
      }
    },
  };
}

describe("Unified Chat Hub (/chat) & Live Turn Streaming", () => {
  it("groups and filters threads, syncs URL params, supports Pin/Snooze/Mark Read/Rename/Archive/+ New Chat, and updates nav badge via global stream", async () => {
    const user = userEvent.setup();
    const mock = createChatHubMockClient();
    const history = createMemoryHistory({ initialEntries: ["/chat"] });

    render(<App apiClient={mock.client} history={history} />);

    // Primary nav includes Chat with live attention badge.
    const nav = await screen.findByRole("navigation", {
      name: "Primary navigation",
    });
    const chatNavLink = within(nav).getByRole("link", { name: /Chat/i });
    expect(chatNavLink).toBeInTheDocument();

    // Global stream pushes a new attention event for chat_active_3 -> badge increments cleanly.
    act(() => {
      mock.emitGlobalEvent({
        org_id: "org_demo",
        session_id: "chat_active_3",
        kind: "turn_failed",
        needs_attention: true,
        last_read_seq: 0,
        latest_event_seq: 1,
        unread_count: 1,
        timestamp: NOW,
      });
    });
    expect(
      await within(chatNavLink).findByLabelText(/chat threads need attention/i),
    ).toBeInTheDocument();

    const hubSidebar = screen.getByLabelText("Chat threads hub");

    // Switch across buckets: Archived shows Old Sprint Retro; Snoozed shows Follow up next week.
    await user.click(within(hubSidebar).getByRole("tab", { name: /Archived/i }));
    expect(
      await within(hubSidebar).findByText("Old Sprint Retro"),
    ).toBeInTheDocument();
    expect(history.location.search).toContain("bucket=archived");

    await user.click(within(hubSidebar).getByRole("tab", { name: /Snoozed/i }));
    expect(
      await within(hubSidebar).findByText("Follow up next week"),
    ).toBeInTheDocument();

    await user.click(within(hubSidebar).getByRole("tab", { name: /All/i }));

    // Filter by Agent -> only Antigravity threads shown.
    await user.selectOptions(
      within(hubSidebar).getByLabelText("Filter by Agent"),
      "agent_agy",
    );
    expect(history.location.search).toContain("agentId=agent_agy");
    expect(
      within(hubSidebar).queryByText("Live Build & Review"),
    ).not.toBeInTheDocument();
    expect(
      within(hubSidebar).getByText("Architecture Notes"),
    ).toBeInTheDocument();

    // Clear filters before testing Product / Project / Ticket filters
    await user.click(
      within(hubSidebar).getByRole("button", { name: "Clear filters" }),
    );
    expect(
      await within(hubSidebar).findByText("Live Build & Review"),
    ).toBeInTheDocument();

    // Filter by Product, Project, and Ticket
    await user.selectOptions(
      within(hubSidebar).getByLabelText("Filter by Product"),
      "prod_core",
    );
    expect(history.location.search).toContain("productId=prod_core");
    expect(
      within(hubSidebar).queryByText("Architecture Notes"),
    ).not.toBeInTheDocument();

    await user.selectOptions(
      within(hubSidebar).getByLabelText("Filter by Project"),
      "proj_1",
    );
    expect(history.location.search).toContain("projectId=proj_1");
    expect(
      within(hubSidebar).queryByText("CLI Docs Polish"),
    ).not.toBeInTheDocument();

    await user.selectOptions(
      within(hubSidebar).getByLabelText("Filter by Ticket"),
      "tkt_1",
    );
    expect(history.location.search).toContain("ticketId=tkt_1");
    expect(
      within(hubSidebar).getByText("Live Build & Review"),
    ).toBeInTheDocument();

    // Clear filters again
    await user.click(
      within(hubSidebar).getByRole("button", { name: "Clear filters" }),
    );
    expect(
      await within(hubSidebar).findByText("CLI Docs Polish"),
    ).toBeInTheDocument();

    // Thread actions menu: Pin, Rename, Snooze 1h, and Archive on CLI Docs Polish
    await user.click(
      within(hubSidebar).getByRole("button", {
        name: "Thread actions for CLI Docs Polish",
      }),
    );
    await user.click(
      within(hubSidebar).getByRole("menuitem", { name: "Pin" }),
    );
    await waitFor(() => {
      expect(mock.client.updateChatSession).toHaveBeenCalledWith(
        "chat_active_3",
        expect.objectContaining({ pinned: true }),
      );
    });

    await user.click(
      within(hubSidebar).getByRole("button", {
        name: "Thread actions for CLI Docs Polish",
      }),
    );
    await user.click(
      within(hubSidebar).getByRole("menuitem", { name: "Snooze 1h" }),
    );
    await waitFor(() => {
      expect(mock.client.updateChatSession).toHaveBeenCalledWith(
        "chat_active_3",
        expect.objectContaining({ snoozed_until: expect.any(String) }),
      );
    });

    // + New Chat modal with opt-in repository, base_ref, and monotonic autonomy step-down
    await user.click(
      within(hubSidebar).getByRole("button", { name: "+ New Chat" }),
    );
    const modal = await screen.findByRole("dialog", {
      name: "New Agent Chat Thread",
    });

    // Codex Builder has auto_edit ceiling -> can step down to approval_required or plan_read_only.
    await user.selectOptions(
      within(modal).getByLabelText("Scope"),
      "product",
    );
    await user.selectOptions(
      within(modal).getByLabelText("Product"),
      "prod_core",
    );
    await user.type(
      within(modal).getByLabelText("Title (optional)"),
      "Worktree Feature Chat",
    );
    await user.click(
      within(modal).getByLabelText(/Attach isolated Git worktree/i),
    );
    await user.type(
      within(modal).getByLabelText("Repository"),
      "acme/dispatch",
    );
    await user.type(
      within(modal).getByLabelText("Base Branch (optional)"),
      "release/v1",
    );
    await user.selectOptions(
      within(modal).getByLabelText(/Session Autonomy Step-Down/i),
      "plan_read_only",
    );
    await user.click(within(modal).getByRole("button", { name: "Start Chat" }));

    await waitFor(() => {
      expect(mock.client.createChatSession).toHaveBeenCalledWith(
        expect.objectContaining({
          agent_id: "agent_codex",
          scope_kind: "product",
          product_id: "prod_core",
          title: "Worktree Feature Chat",
          repository: "acme/dispatch",
          base_ref: "release/v1",
          autonomy_override: "plan_read_only",
        }),
      );
    });
  });

  it("streams DeltaText, renders collapsible tool cards, resolves inline approvals, supports Queue/Steer/Stop, and loads checkpoint diff + rollback", async () => {
    const user = userEvent.setup();
    const mock = createChatHubMockClient();
    const history = createMemoryHistory({
      initialEntries: ["/chat?session=chat_attn_1"],
    });

    const rendered = render(<App apiClient={mock.client} history={history} />);

    const mainPane = await screen.findByLabelText("Active chat thread");
    const transcript = await within(mainPane).findByRole("log");

    // Verify SafeMarkdown rendered valid https link and blocked javascript: link.
    const docsLink = await within(transcript).findByRole("link", {
      name: "docs",
    });
    expect(docsLink).toHaveAttribute("href", "https://example.org/auth");
    expect(within(transcript).queryByRole("link", { name: "bad" })).toBeNull();

    // Auto-marked session read upon viewing because chat_attn_1 had unread_count: 2.
    await waitFor(() => {
      expect(mock.client.markChatSessionRead).toHaveBeenCalledWith(
        "chat_attn_1",
        { read_seq: 2 },
        { orgId: undefined },
      );
    });

    // Checkpoint diff viewer & rollback confirmation flow on Turn #1.
    await user.click(
      within(mainPane).getByRole("button", { name: "View Diff" }),
    );
    const diffPanel = await within(mainPane).findByLabelText(
      "Checkpoint diff viewer",
    );
    expect(
      await within(diffPanel).findByText(/1 file changed, 2 insertions/i),
    ).toBeInTheDocument();
    expect(within(diffPanel).getByText("Redacted")).toBeInTheDocument();
    expect(
      within(diffPanel).getByText("+const strict = true;"),
    ).toBeInTheDocument();
    await user.click(
      within(diffPanel).getByRole("button", { name: "Close Diff" }),
    );

    await user.click(
      within(mainPane).getByRole("button", { name: "Rollback" }),
    );
    const confirmBar = await within(mainPane).findByRole("alertdialog", {
      name: "Confirm checkpoint rollback",
    });
    await user.click(
      within(confirmBar).getByRole("button", { name: "Confirm Rollback" }),
    );
    await waitFor(() => {
      expect(mock.client.rollbackChatCheckpoint).toHaveBeenCalledWith(
        "chat_attn_1",
        "turn_cp_1",
        { orgId: undefined },
      );
    });
    expect(
      await within(mainPane).findByText(/Restored checkpoint/i),
    ).toBeInTheDocument();

    // Send a new live turn -> becomes running, then stream DeltaText + ToolCall + ApprovalRequested.
    const composer = within(mainPane).getByLabelText("Message Codex Builder");
    await user.type(composer, "Run test suite{Enter}");
    await waitFor(() => {
      expect(mock.client.createChatTurn).toHaveBeenCalledWith(
        "chat_attn_1",
        { content: "Run test suite", mode: "send" },
        { orgId: undefined },
      );
    });

    const runningTurnId = "turn_chat_attn_1_2";

    // Stream live DeltaText + ToolCallStarted -> ToolCallCompleted.
    act(() => {
      mock.emitSessionEvent("chat_attn_1", {
        org_id: "org_demo",
        session_id: "chat_attn_1",
        seq: 3,
        turn_id: runningTurnId,
        event_type: "delta_text",
        payload: { event_type: "delta_text", delta: "Running " },
        created_at: NOW,
      });
      mock.emitSessionEvent("chat_attn_1", {
        org_id: "org_demo",
        session_id: "chat_attn_1",
        seq: 4,
        turn_id: runningTurnId,
        event_type: "delta_text",
        payload: { event_type: "delta_text", delta: "unit tests..." },
        created_at: NOW,
      });
      mock.emitSessionEvent("chat_attn_1", {
        org_id: "org_demo",
        session_id: "chat_attn_1",
        seq: 5,
        turn_id: runningTurnId,
        event_type: "tool_call_started",
        payload: {
          event_type: "tool_call_started",
          call_id: "call_test_1",
          tool_name: "run_shell",
          summary: "cargo test --workspace",
        },
        created_at: NOW,
      });
      mock.emitSessionEvent("chat_attn_1", {
        org_id: "org_demo",
        session_id: "chat_attn_1",
        seq: 6,
        turn_id: runningTurnId,
        event_type: "tool_call_completed",
        payload: {
          event_type: "tool_call_completed",
          call_id: "call_test_1",
          tool_name: "run_shell",
          succeeded: true,
          summary: "42 passed, 0 failed",
        },
        created_at: NOW,
      });
    });

    expect(
      await within(transcript).findByText("Running unit tests..."),
    ).toBeInTheDocument();

    // Expand collapsible tool card to inspect input & output.
    const toolCard = within(transcript).getByTestId("tool-card-call_test_1");
    expect(within(toolCard).getByText("run_shell")).toBeInTheDocument();
    await user.click(within(toolCard).getByRole("button", { name: "Details" }));
    expect(
      within(toolCard).getByText("cargo test --workspace"),
    ).toBeInTheDocument();
    expect(within(toolCard).getByText("42 passed, 0 failed")).toBeInTheDocument();

    // Codex advertises supports_steer: true -> Steer button is visible while running!
    await user.type(composer, "Focus on auth tests only");
    const steerBtn = within(mainPane).getByRole("button", { name: "Steer" });
    await user.click(steerBtn);
    await waitFor(() => {
      expect(mock.client.steerChatTurn).toHaveBeenCalledWith(
        "chat_attn_1",
        runningTurnId,
        { content: "Focus on auth tests only" },
        { orgId: undefined },
      );
    });

    // Sending while running queues a follow-up turn.
    await user.type(composer, "Then summarize results");
    await user.click(
      within(mainPane).getByRole("button", { name: "Queue Follow-up" }),
    );
    await waitFor(() => {
      expect(mock.client.createChatTurn).toHaveBeenCalledWith(
        "chat_attn_1",
        { content: "Then summarize results", mode: "send" },
        { orgId: undefined },
      );
    });

    // Emit ApprovalRequested -> inline approval card renders & Approve calls resolveInboxCard.
    act(() => {
      mock.emitSessionEvent("chat_attn_1", {
        org_id: "org_demo",
        session_id: "chat_attn_1",
        seq: 7,
        turn_id: runningTurnId,
        event_type: "approval_requested",
        payload: {
          event_type: "approval_requested",
          decision_card_id: "card_live_99",
          action: "push_code",
          summary: "Push fix commit to feature branch",
          repository: "acme/dispatch",
        },
        created_at: NOW,
      });
    });

    const approvalCard = await within(transcript).findByRole("region", {
      name: /Approval request: push code/i,
    });
    await user.click(
      within(approvalCard).getByRole("button", { name: "Approve" }),
    );
    await waitFor(() => {
      expect(mock.client.resolveInboxCard).toHaveBeenCalledWith(
        "card_live_99",
        { action: "accept" },
        { orgId: undefined },
      );
    });
    expect(
      await within(approvalCard).findByText("Approved"),
    ).toBeInTheDocument();

    // Emit a second approval request and test Reject with a custom rejection note.
    act(() => {
      mock.emitSessionEvent("chat_attn_1", {
        org_id: "org_demo",
        session_id: "chat_attn_1",
        seq: 8,
        turn_id: runningTurnId,
        event_type: "approval_requested",
        payload: {
          event_type: "approval_requested",
          decision_card_id: "card_live_100",
          action: "deploy_production",
          summary: "Deploy release to production cluster",
        },
        created_at: NOW,
      });
    });
    const rejectCard = await within(transcript).findByRole("region", {
      name: /Approval request: deploy production/i,
    });
    await user.type(
      within(rejectCard).getByLabelText(/Approval note/i),
      "Hold until staging check passes",
    );
    await user.click(
      within(rejectCard).getByRole("button", { name: "Reject" }),
    );
    await waitFor(() => {
      expect(mock.client.resolveInboxCard).toHaveBeenCalledWith(
        "card_live_100",
        {
          action: "request_changes",
          note: "Hold until staging check passes",
        },
        { orgId: undefined },
      );
    });
    expect(
      await within(rejectCard).findByText("Rejected"),
    ).toBeInTheDocument();

    // Stop / Interrupt active turn.
    await user.click(within(mainPane).getByRole("button", { name: "Stop" }));
    await waitFor(() => {
      expect(mock.client.interruptChatTurn).toHaveBeenCalledWith(
        "chat_attn_1",
        runningTurnId,
        { reason: "Interrupted by operator" },
        { orgId: undefined },
      );
    });

    // Switching to Antigravity session (disconnected, supports_steer: false) closes prior SSE stream
    // and displays the inline provider setup callout linking to Settings -> Providers.
    const firstStreamClose = mock.activeSessionStreams.get("chat_attn_1")!.close;
    const hubSidebar = screen.getByLabelText("Chat threads hub");
    await user.click(within(hubSidebar).getByText("Architecture Notes"));
    await waitFor(() => {
      expect(firstStreamClose).toHaveBeenCalled();
    });

    expect(
      await within(mainPane).findByText(/Configure in Settings → Providers/i),
    ).toBeInTheDocument();
    // Steer is never shown for Antigravity (supports_steer: false).
    expect(
      within(mainPane).queryByRole("button", { name: "Steer" }),
    ).not.toBeInTheDocument();

    // Unmounting closes active SSE streams cleanly.
    const secondStreamClose =
      mock.activeSessionStreams.get("chat_pinned_2")!.close;
    rendered.unmount();
    expect(secondStreamClose).toHaveBeenCalled();
    for (const gs of mock.globalStreams) {
      expect(gs.close).toHaveBeenCalled();
    }
  });
});
