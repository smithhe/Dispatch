import { createMemoryHistory } from "@tanstack/react-router";
import { act, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";
import type {
  ChatSessionStreamOptions,
  DispatchApiClient,
  GlobalChatStreamOptions,
} from "../api/client";
import { App } from "../App";
import { formatLocalDatetimeInputValue } from "../lib/chatRuntime";
import {
  apiError,
  createDeferred,
  createFakeWorkspace,
  createStreamController,
  makeChatEvent,
  makeChatSession,
  NOW,
} from "../test/fakeClient";
import { renderApp } from "../test/renderWithClient";
import type {
  AgentChatEventItem,
  AgentChatMessageItem,
  AgentChatSessionSummary,
  AgentChatTurnItem,
  ChatContextUsage,
  OrgChatStreamEvent,
} from "../types";

function createChatHubMockClient() {
  const nowDate = new Date();
  const nowIso = nowDate.toISOString();
  const futureSnoozeIso = new Date(
    nowDate.getTime() + 7 * 86_400_000,
  ).toISOString();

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
      pinned: true,
      status: "active",
      needs_attention: true,
      unread_count: 2,
      last_read_seq: 0,
      latest_event_seq: 2,
      message_count: 2,
      last_message_preview: "Ready to patch auth handler.",
      created_at: nowIso,
      updated_at: nowIso,
      last_message_at: nowIso,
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
      created_at: nowIso,
      updated_at: nowIso,
      last_message_at: nowIso,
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
      created_at: nowIso,
      updated_at: nowIso,
      last_message_at: nowIso,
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
      snoozed_until: futureSnoozeIso,
      needs_attention: false,
      unread_count: 0,
      last_read_seq: 0,
      latest_event_seq: 0,
      message_count: 0,
      created_at: nowIso,
      updated_at: nowIso,
      last_message_at: nowIso,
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
      needs_attention: true,
      unread_count: 3,
      last_read_seq: 0,
      latest_event_seq: 3,
      message_count: 0,
      created_at: nowIso,
      updated_at: nowIso,
      last_message_at: nowIso,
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
        created_at: nowIso,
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
        created_at: nowIso,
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
        created_at: nowIso,
      },
    ],
    chat_active_3: [],
    chat_snoozed_4: [],
    chat_archived_5: [],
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
        created_at: nowIso,
        completed_at: nowIso,
      },
    ],
    chat_pinned_2: [],
    chat_active_3: [],
    chat_snoozed_4: [],
    chat_archived_5: [],
  };

  const eventsBySession: Record<string, AgentChatEventItem[]> = {
    chat_attn_1: [],
    chat_pinned_2: [],
    chat_active_3: [],
    chat_snoozed_4: [],
    chat_archived_5: [],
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
          created_at: nowIso,
          updated_at: nowIso,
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
          created_at: nowIso,
          updated_at: nowIso,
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
          created_at: nowIso,
          updated_at: nowIso,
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
          created_at: nowIso,
          updated_at: nowIso,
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
        created_at: nowIso,
        updated_at: nowIso,
        last_message_at: nowIso,
      };
      sessions = [created, ...sessions];
      messagesBySession[created.id] = [];
      turnsBySession[created.id] = [];
      eventsBySession[created.id] = [];
      return { session: created, messages: [] };
    }),
    getChatSession: vi.fn(async (sessionId, orgIdOrOptions) => {
      const session = sessions.find((s) => s.id === sessionId)!;
      const all = messagesBySession[sessionId] ?? [];
      const opts =
        typeof orgIdOrOptions === "object" && orgIdOrOptions !== null
          ? orgIdOrOptions
          : {};
      if (opts.limit !== undefined || opts.beforeSeq !== undefined) {
        const filtered =
          opts.beforeSeq !== undefined
            ? all.filter((m) => m.seq < opts.beforeSeq!)
            : all;
        const limit = opts.limit ?? 30;
        const page = filtered.slice(-limit);
        return {
          session,
          messages: page,
          has_more: filtered.length > page.length,
          oldest_seq: page[0]?.seq,
        };
      }
      return {
        session,
        messages: all,
        has_more: false,
        oldest_seq: all[0]?.seq,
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
        updated_at: new Date().toISOString(),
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
        updated_at: new Date().toISOString(),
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
        created_at: nowIso,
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
        created_at: nowIso,
      };
      turnsBySession[sessionId] = [...priorTurns, newTurn];
      return {
        session: existing,
        turn: newTurn,
        owner_message: ownerMsg,
      };
    }),
    listChatTurns: vi.fn(async (sessionId, orgIdOrOptions) => {
      const all = turnsBySession[sessionId] ?? [];
      const opts =
        typeof orgIdOrOptions === "object" && orgIdOrOptions !== null
          ? orgIdOrOptions
          : {};
      if (opts.limit !== undefined || opts.beforeTurnSeq !== undefined) {
        const filtered =
          opts.beforeTurnSeq !== undefined
            ? all.filter((t) => t.turn_seq < opts.beforeTurnSeq!)
            : all;
        const limit = opts.limit ?? 30;
        const page = filtered.slice(-limit);
        return {
          session_id: sessionId,
          turns: page,
          has_more: filtered.length > page.length,
          oldest_turn_seq: page[0]?.turn_seq,
        };
      }
      return {
        session_id: sessionId,
        turns: all,
        has_more: false,
        oldest_turn_seq: all[0]?.turn_seq,
      };
    }),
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
        created_at: nowIso,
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
          created_at: nowIso,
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
    resolveChatApproval: vi.fn(async (sessionId, cardId, body) => ({
      session_id: sessionId,
      decision_card_id: cardId,
      approved: body.approve,
      resolution: body.approve ? "approved" : "rejected",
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
        created_at: nowIso,
        resolution: {
          action: body.action,
          note: body.note ?? undefined,
          resolved_by: "owner",
          resolved_at: nowIso,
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
    listChatSkills: vi.fn(async () => ({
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
      skills: [
        {
          name: "code-review",
          description: "Audit a pull request for bugs and security issues",
          source: "workspace" as const,
        },
        {
          name: "triage-bug",
          description: "Reproduce and isolate a failing test case",
          source: "user" as const,
        },
      ],
    })),
    compactChatSession: vi.fn(async (sessionId: string) => {
      const session = sessions.find((s) => s.id === sessionId)!;
      const compactedAt = new Date().toISOString();
      const updated = {
        ...session,
        updated_at: compactedAt,
      };
      sessions = sessions.map((s) => (s.id === sessionId ? updated : s));
      return {
        session: updated,
        context_usage: {
          used_tokens: 18000,
          max_tokens: 200000,
          percent_used: 9,
          compacted_at: compactedAt,
        },
      };
    }),
    openGlobalChatStream: vi.fn((opts: GlobalChatStreamOptions) => {
      const close = vi.fn();
      globalStreams.push({ opts, close });
      opts.onStateChange?.("open");
      return { close };
    }),
    listCommsRooms: vi.fn(async () => ({
      org_id: "org_demo",
      rooms: [],
    })),
    openCommsEventsStream: vi.fn(() => ({ close: vi.fn() })),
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
    nowIso,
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

type ChatHubMock = ReturnType<typeof createChatHubMockClient>;

/** Opens Chat at a URL and waits for the thread list and the thread beside it. */
async function openChatHub(path: string, mock = createChatHubMockClient()) {
  const user = userEvent.setup();
  const history = createMemoryHistory({ initialEntries: [path] });
  const { unmount } = render(<App apiClient={mock.client} history={history} />);
  const threads = await screen.findByRole("complementary", {
    name: "Chat threads hub",
  });
  await within(threads).findAllByRole("button", { name: /^Thread actions for / });
  const thread = screen.getByRole("region", { name: "Active chat thread" });
  return { ...mock, history, thread, threads, unmount, user };
}

/** Opens one thread and waits for its transcript. */
async function openThread(
  sessionId = "chat_attn_1",
  mock = createChatHubMockClient(),
) {
  const hub = await openChatHub(`/chat?session=${sessionId}`, mock);
  const transcript = await within(hub.thread).findByRole("log");
  return { ...hub, transcript };
}

/** A thread's own button, whose name goes on with its time, agent, and status. */
function threadRow(list: HTMLElement, title: string) {
  return within(list).getByRole("button", {
    name: (name) => name.replace(/^Pinned\s*/, "").startsWith(title),
  });
}

function hasThread(list: HTMLElement, title: string) {
  return within(list).queryByTitle(title) !== null;
}

/** The titles of the threads listed in one part of the sidebar. */
function threadTitles(list: HTMLElement) {
  return within(list)
    .queryAllByRole("button", { name: /^Thread actions for / })
    .map((menu) =>
      menu.getAttribute("aria-label")!.replace("Thread actions for ", ""),
    );
}

// Later than anything the server already reported, and later each time.
let announcedAt = 0;

/** Announces a change of a thread over the org-wide stream, as the server would. */
function announce(
  mock: Pick<ChatHubMock, "emitGlobalEvent">,
  ...events: (Partial<OrgChatStreamEvent> &
    Pick<OrgChatStreamEvent, "session_id" | "kind">)[]
) {
  act(() => {
    for (const event of events) {
      // Mocks stamp their threads with the current time, however long this file has been running.
      announcedAt = Math.max(announcedAt + 500, Date.now() + 60_000);
      mock.emitGlobalEvent({
        org_id: "org_demo",
        needs_attention: false,
        last_read_seq: 0,
        latest_event_seq: 1,
        unread_count: 0,
        timestamp: new Date(announcedAt).toISOString(),
        ...event,
      });
    }
  });
}

/** Sends events of one turn over the stream of the open thread. */
function streamTurn(
  mock: Pick<ChatHubMock, "emitSessionEvent" | "nowIso">,
  turnId: string,
  events: readonly (readonly [
    seq: number,
    type: AgentChatEventItem["event_type"],
    payload: Record<string, unknown>,
  ])[],
) {
  act(() => {
    for (const [seq, event_type, payload] of events) {
      mock.emitSessionEvent("chat_attn_1", {
        org_id: "org_demo",
        session_id: "chat_attn_1",
        seq,
        turn_id: turnId,
        event_type,
        payload: { event_type, ...payload },
        created_at: mock.nowIso,
      });
    }
  });
}

type OpenThread = Awaited<ReturnType<typeof openThread>>;

const composerOf = ({ thread }: Pick<OpenThread, "thread">) =>
  within(thread).getByLabelText<HTMLTextAreaElement>("Message Codex Builder");

/** The turn that `startTurn` starts: the thread already has one finished turn. */
const LIVE_TURN = "turn_chat_attn_1_2";

/** Sends a message, which leaves its turn running until the test ends it. */
async function startTurn(opened: OpenThread, text = "Run test suite") {
  const composer = composerOf(opened);
  await waitFor(() => expect(composer).toBeEnabled());
  await opened.user.type(composer, `${text}{Enter}`);
  await within(opened.thread).findByRole("button", { name: "Stop" });
}

describe("Chat thread list", () => {
  it("shares one live stream with the shell and closes it when the app goes away", async () => {
    const hub = await openChatHub("/chat");
    await waitFor(() =>
      expect(hub.client.openGlobalChatStream).toHaveBeenCalledTimes(1),
    );
    expect(hub.client.openGlobalChatStream).toHaveBeenCalledWith(
      expect.objectContaining({ orgId: "org_demo" }),
    );

    hub.unmount();
    expect(hub.globalStreams[0]!.close).toHaveBeenCalledTimes(1);
  });

  it("marks a preselected thread read only once the owner opens it", async () => {
    const { client, history, threads, user } = await openChatHub("/chat");
    await user.click(
      within(threads).getByRole("button", { name: "Focus Pinned threads" }),
    );
    // Neither the preselection nor a filter counts as opening the thread.
    expect(history.location.search).toBe("?bucket=pinned");
    expect(client.markChatSessionRead).not.toHaveBeenCalled();

    await user.click(threadRow(threads, "Live Build & Review"));
    await waitFor(() =>
      expect(client.markChatSessionRead).toHaveBeenCalledWith(
        "chat_attn_1",
        { read_seq: 2 },
        { orgId: undefined },
      ),
    );
    expect(history.location.search).toContain("session=chat_attn_1");
  });

  it("shows all threads for a bucket it does not know", async () => {
    const { threads } = await openChatHub("/chat?bucket=bogus");
    expect(
      within(threads).getByRole("region", { name: "Pinned" }),
    ).toBeInTheDocument();
    expect(
      within(threads).getByRole("region", { name: "Active" }),
    ).toBeInTheDocument();
    expect(
      within(
        within(threads).getByRole("button", { name: "Filter threads" }),
      ).queryByLabelText(/active filter/),
    ).toBeNull();
  });

  it("counts a thread that asks for attention in the Direct badge, but never an archived one", async () => {
    const hub = await openChatHub("/chat");
    const direct = within(
      screen.getByRole("navigation", { name: "Chat workspace sections" }),
    ).getByRole("link", { name: /^Direct/ });
    expect(
      await within(direct).findByLabelText("1 chat needs attention"),
    ).toBeInTheDocument();

    announce(hub, {
      session_id: "chat_archived_5",
      kind: "session_snapshot",
      needs_attention: true,
      latest_event_seq: 3,
      unread_count: 3,
    });
    expect(
      within(direct).getByLabelText("1 chat needs attention"),
    ).toBeInTheDocument();

    announce(hub, {
      session_id: "chat_active_3",
      kind: "turn_failed",
      needs_attention: true,
      unread_count: 1,
    });
    expect(
      await within(direct).findByLabelText("2 chats need attention"),
    ).toBeInTheDocument();
  });

  it("lists each thread with its agent and age, and nothing longer", async () => {
    const { threads } = await openChatHub("/chat");
    const row = threadRow(threads, "Architecture Notes");
    expect(within(row).getByText("Antigravity Planner")).toBeInTheDocument();
    expect(within(row).getByText("now")).toBeInTheDocument();
    // A settled thread is not worth a badge.
    expect(within(row).queryByText("Done")).toBeNull();

    for (const absent of [
      "Chat Hub",
      "Ready to patch auth handler.",
      "Design review summary.",
      "Dispatch Core",
      "Codex",
      "Antigravity",
    ]) {
      expect(within(threads).queryByText(absent)).toBeNull();
    }
    expect(
      within(threads).queryByRole("dialog", { name: "Thread filters" }),
    ).toBeNull();
  });

  it("marks threads that need attention where they are, without a section of their own", async () => {
    const hub = await openChatHub("/chat");
    const pinned = within(hub.threads).getByRole("region", { name: "Pinned" });
    const active = within(hub.threads).getByRole("region", { name: "Active" });
    const attention = (list: HTMLElement, title: string) =>
      within(threadRow(list, title)).queryByText("Needs attention");
    expect(attention(pinned, "Live Build & Review")).toBeInTheDocument();
    expect(attention(pinned, "Architecture Notes")).toBeNull();
    expect(attention(active, "CLI Docs Polish")).toBeNull();

    announce(hub, {
      session_id: "chat_active_3",
      kind: "turn_failed",
      needs_attention: true,
      unread_count: 1,
    });
    await waitFor(() =>
      expect(attention(active, "CLI Docs Polish")).toBeInTheDocument(),
    );
    expect(
      within(hub.threads).queryByRole("heading", { name: /Needs Attention/i }),
    ).toBeNull();
  });

  it("keeps snoozed threads folded away in a footer", async () => {
    const { threads, user } = await openChatHub("/chat");
    const footer = within(threads).getByLabelText("Snoozed threads");
    const toggle = within(footer).getByRole("button", { name: /^Snoozed\b/ });
    expect(toggle).toHaveAttribute("aria-expanded", "false");
    expect(hasThread(threads, "Follow up next week")).toBe(false);

    await user.click(toggle);
    expect(toggle).toHaveAttribute("aria-expanded", "true");
    expect(
      within(threadRow(footer, "Follow up next week")).getByText("Snoozed"),
    ).toBeInTheDocument();

    await user.click(toggle);
    expect(toggle).toHaveAttribute("aria-expanded", "false");
    expect(hasThread(threads, "Follow up next week")).toBe(false);
  });

  it("shows progress in place of the age until the last queued turn has ended", async () => {
    const hub = await openChatHub("/chat");
    const row = threadRow(hub.threads, "Architecture Notes");
    const progress = () => within(row).queryByLabelText("In progress");
    const turn = (
      turn_id: string,
      kind: OrgChatStreamEvent["kind"],
      turn_status: OrgChatStreamEvent["turn_status"],
      seq: number,
    ) => ({
      session_id: "chat_pinned_2",
      kind,
      turn_id,
      turn_status,
      last_read_seq: seq,
      latest_event_seq: seq,
    });
    expect(progress()).toBeNull();

    announce(
      hub,
      turn("turn_a", "turn_started", "running", 1),
      turn("turn_b", "turn_queued", "queued", 2),
    );
    expect(await within(row).findByLabelText("In progress")).toBeInTheDocument();
    expect(within(row).queryByText("now")).toBeNull();

    announce(hub, turn("turn_a", "turn_completed", "completed", 3));
    expect(progress()).toBeInTheDocument();

    announce(hub, turn("turn_b", "turn_completed", "completed", 4));
    await waitFor(() => expect(progress()).toBeNull());
    expect(within(row).getByText("now")).toBeInTheDocument();
    expect(within(row).queryByText("Done")).toBeNull();
  });

  it("shows a background thread as running from a snapshot alone", async () => {
    const hub = await openThread("chat_pinned_2");
    announce(hub, {
      session_id: "chat_active_3",
      kind: "session_snapshot",
      turn_id: "turn_bg_active",
      turn_status: "running",
    });
    expect(
      await within(threadRow(hub.threads, "CLI Docs Polish")).findByLabelText(
        "In progress",
      ),
    ).toBeInTheDocument();
  });
});

describe("Chat thread filters", () => {
  async function openFilters(path = "/chat") {
    const hub = await openChatHub(path);
    const toggle = within(hub.threads).getByRole("button", {
      name: "Filter threads",
    });
    await hub.user.click(toggle);
    const filters = within(hub.threads).getByRole("dialog", {
      name: "Thread filters",
    });
    return { ...hub, filters, toggle };
  }

  it("switches between buckets, and counts the bucket as a filter", async () => {
    const { client, filters, history, threads, toggle, user } =
      await openFilters();
    const choose = (bucket: RegExp) =>
      user.click(within(filters).getByRole("tab", { name: bucket }));

    await choose(/Needs Attention/);
    expect(history.location.search).toBe("?bucket=attention");
    expect(threadTitles(threads)).toContain("Live Build & Review");
    expect(hasThread(threads, "CLI Docs Polish")).toBe(false);
    expect(
      within(toggle).getByLabelText("1 active filter"),
    ).toBeInTheDocument();

    // A pinned thread that also needs attention is in both.
    await choose(/Pinned/);
    expect(history.location.search).toBe("?bucket=pinned");
    expect(hasThread(threads, "Live Build & Review")).toBe(true);
    expect(hasThread(threads, "Architecture Notes")).toBe(true);

    await choose(/Snoozed/);
    expect(hasThread(threads, "Follow up next week")).toBe(true);
    // The footer would only repeat the list above it.
    expect(within(threads).queryByLabelText("Snoozed threads")).toBeNull();

    await choose(/All/);
    expect(history.location.search).toBe("");
    expect(client.markChatSessionRead).not.toHaveBeenCalled();
  });

  it("leaves archived threads to their own footer", async () => {
    const { filters, threads } = await openFilters();
    expect(within(filters).queryByRole("tab", { name: /Archived/ })).toBeNull();
    expect(
      within(threads).getByLabelText("Archived threads"),
    ).toBeInTheDocument();
  });

  it("filters by agent, until the filters are cleared", async () => {
    const { filters, history, threads, user } = await openFilters();
    await user.selectOptions(
      within(filters).getByLabelText("Filter by Agent"),
      "agent_agy",
    );
    expect(history.location.search).toBe("?agentId=agent_agy");
    expect(hasThread(threads, "Architecture Notes")).toBe(true);
    expect(hasThread(threads, "Live Build & Review")).toBe(false);

    await user.click(
      within(filters).getByRole("button", { name: "Clear filters" }),
    );
    expect(history.location.search).toBe("");
    expect(hasThread(threads, "Live Build & Review")).toBe(true);
  });

  it("narrows from a product to a project to a ticket", async () => {
    const { filters, history, threads, toggle, user } = await openFilters();
    await user.selectOptions(
      within(filters).getByLabelText("Filter by Product"),
      "prod_core",
    );
    expect(hasThread(threads, "CLI Docs Polish")).toBe(true);
    await user.selectOptions(
      within(filters).getByLabelText("Filter by Project"),
      "proj_1",
    );
    expect(hasThread(threads, "CLI Docs Polish")).toBe(false);
    await user.selectOptions(
      within(filters).getByLabelText("Filter by Ticket"),
      "tkt_1",
    );
    expect(history.location.search).toContain("ticketId=tkt_1");
    expect(
      within(toggle).getByLabelText("3 active filters"),
    ).toBeInTheDocument();
    expect(hasThread(threads, "Live Build & Review")).toBe(true);
  });

  it("closes with Escape, back to the button that opened it", async () => {
    const { filters, toggle, user } = await openFilters();
    await user.keyboard("{Escape}");
    expect(filters).not.toBeInTheDocument();
    expect(toggle).toHaveFocus();
  });
});

describe("Chat thread sections and search", () => {
  const archivedFooter = (threads: HTMLElement) =>
    within(threads).queryByLabelText("Archived threads");

  it("unfolds archived threads in their footer", async () => {
    const { threads, user } = await openChatHub("/chat");
    const footer = archivedFooter(threads)!;
    const toggle = within(footer).getByRole("button", { name: /^Archived\b/ });
    expect(hasThread(threads, "Old Sprint Retro")).toBe(false);
    await user.click(toggle);
    expect(hasThread(footer, "Old Sprint Retro")).toBe(true);
    await user.click(toggle);
    expect(hasThread(threads, "Old Sprint Retro")).toBe(false);
  });

  it.each([
    [
      "Pinned",
      "?bucket=pinned",
      ["Live Build & Review", "Architecture Notes"],
    ],
    ["Active", "?bucket=active", ["CLI Docs Polish"]],
    ["Archived", "?bucket=archived", ["Old Sprint Retro"]],
  ])("focuses the %s section, and returns to all", async (name, url, titles) => {
    const { history, threads, user } = await openChatHub("/chat");
    await user.click(
      within(threads).getByRole("button", { name: `Focus ${name} threads` }),
    );
    expect(history.location.search).toBe(url);
    const focused = within(threads).getByLabelText("Filtered chat threads");
    await waitFor(() =>
      expect(threadTitles(focused).sort()).toEqual([...titles].sort()),
    );
    // The focused list takes the place of the footer, so no thread is listed twice.
    if (name === "Archived") expect(archivedFooter(threads)).toBeNull();

    await user.click(
      within(threads).getByRole("button", { name: "Show all threads" }),
    );
    expect(history.location.search).toBe("");
    expect(archivedFooter(threads)).toBeInTheDocument();
  });

  it("keeps an unread thread in the focused Active section", async () => {
    const hub = await openChatHub("/chat?bucket=active");
    announce(hub, {
      session_id: "chat_active_3",
      kind: "turn_failed",
      needs_attention: true,
      unread_count: 1,
    });
    await within(threadRow(hub.threads, "CLI Docs Polish")).findByText(
      "Needs attention",
    );
  });

  it("offers the way back even when nothing in the focused section matches", async () => {
    const { threads, user } = await openChatHub("/chat?bucket=archived");
    await user.type(
      within(threads).getByLabelText("Search threads"),
      "NoSuchThreadXYZ",
    );
    expect(
      within(threads).getByText("No threads match this filter."),
    ).toBeInTheDocument();
    expect(
      within(threads).getByRole("button", { name: "Show all threads" }),
    ).toBeInTheDocument();
  });

  it("marks what a search matched and hides the rest", async () => {
    const { threads, user } = await openChatHub("/chat");
    await user.type(
      within(threads).getByLabelText("Search threads"),
      "Architecture",
    );
    expect(
      within(threadRow(threads, "Architecture Notes")).getByRole("mark"),
    ).toHaveTextContent(/^Architecture$/);
    expect(hasThread(threads, "Live Build & Review")).toBe(false);
  });

  it("unfolds the archived footer for a match inside it", async () => {
    const { threads, user } = await openChatHub("/chat");
    await user.type(
      within(threads).getByLabelText("Search threads"),
      "Old Sprint",
    );
    const row = threadRow(archivedFooter(threads)!, "Old Sprint Retro");
    expect(within(row).getByRole("mark")).toHaveTextContent(/^Old Sprint$/);
    expect(within(row).getByText("Archived")).toBeInTheDocument();
  });
});

describe("Chat thread actions", () => {
  async function openMenu(
    { threads, user }: Pick<OpenThread, "threads" | "user">,
    title: string,
  ) {
    await user.click(
      within(threads).getByRole("button", {
        name: `Thread actions for ${title}`,
      }),
    );
    return screen.getByRole("menu", { name: `Actions for ${title}` });
  }

  const expectUpdate = (
    { client }: Pick<ChatHubMock, "client">,
    sessionId: string,
    change: object,
  ) =>
    waitFor(() =>
      expect(client.updateChatSession).toHaveBeenLastCalledWith(
        sessionId,
        expect.objectContaining(change),
      ),
    );

  it.each([
    ["Pin", { pinned: true }],
    ["Mark Unread", { needs_attention: true }],
  ])("applies %s from the thread's menu", async (action, change) => {
    const hub = await openChatHub("/chat?session=chat_pinned_2");
    const menu = await openMenu(hub, "CLI Docs Polish");
    // The list scrolls, and would clip a menu of its own.
    expect(hub.threads).not.toContainElement(menu);
    await hub.user.click(within(menu).getByRole("menuitem", { name: action }));
    await expectUpdate(hub, "chat_active_3", change);
  });

  it("renames a thread in place", async () => {
    const hub = await openChatHub("/chat?session=chat_pinned_2");
    const { threads, user } = hub;
    const menu = await openMenu(hub, "CLI Docs Polish");
    await user.click(within(menu).getByRole("menuitem", { name: "Rename" }));
    const input = within(threads).getByLabelText("Rename thread CLI Docs Polish");
    await user.clear(input);
    await user.type(input, "CLI Reference Guide");
    await user.click(within(threads).getByRole("button", { name: "Save" }));
    await expectUpdate(hub, "chat_active_3", { title: "CLI Reference Guide" });
    await waitFor(() =>
      expect(hasThread(threads, "CLI Reference Guide")).toBe(true),
    );
  });

  it("snoozes until a chosen time, which must be in the future", async () => {
    const hub = await openChatHub("/chat?session=chat_pinned_2");
    const { client, user } = hub;
    const menu = await openMenu(hub, "CLI Docs Polish");
    const until = within(menu).getByLabelText("Custom snooze");
    const choose = async (offsetMs: number) => {
      const value = formatLocalDatetimeInputValue(
        new Date(Date.now() + offsetMs),
      );
      fireEvent.change(until, { target: { value } });
      await user.click(within(menu).getByRole("button", { name: "Set Snooze" }));
      return new Date(value).toISOString();
    };

    await choose(-3_600_000);
    expect(
      await within(menu).findByText(/must be in the future/i),
    ).toBeInTheDocument();
    expect(client.updateChatSession).not.toHaveBeenCalled();

    const snoozed_until = await choose(2 * 86_400_000);
    await expectUpdate(hub, "chat_active_3", { snoozed_until });
  });

  it("wakes a snoozed thread", async () => {
    const hub = await openChatHub("/chat?session=chat_pinned_2&bucket=snoozed");
    const menu = await openMenu(hub, "Follow up next week");
    await hub.user.click(
      within(menu).getByRole("menuitem", { name: "Clear Snooze" }),
    );
    await expectUpdate(hub, "chat_snoozed_4", { clear_snoozed_until: true });
  });

  it("restores an archived thread", async () => {
    const hub = await openChatHub("/chat?session=chat_pinned_2");
    await hub.user.click(
      within(hub.threads).getByRole("button", { name: /^Archived\b/ }),
    );
    const menu = await openMenu(hub, "Old Sprint Retro");
    await hub.user.click(
      within(menu).getByRole("menuitem", { name: "Unarchive" }),
    );
    await expectUpdate(hub, "chat_archived_5", { status: "active" });
  });

  it("keeps a thread's menu open while the transcript scrolls", async () => {
    const opened = await openThread();
    const menu = await openMenu(opened, "Architecture Notes");
    fireEvent.scroll(opened.transcript);
    expect(menu).toBeInTheDocument();
    await opened.user.keyboard("{Escape}");
    expect(menu).not.toBeInTheDocument();
  });
});

describe("New Chat dialog", () => {
  async function openNewChat() {
    const hub = await openChatHub("/chat?session=chat_pinned_2");
    await hub.user.click(
      within(hub.threads).getByRole("button", { name: "New Chat" }),
    );
    const dialog = await screen.findByRole("dialog", {
      name: "New Agent Chat Thread",
    });
    const field = <T extends HTMLElement = HTMLElement>(name: string | RegExp) =>
      within(dialog).getByLabelText<T>(name);
    return {
      ...hub,
      dialog,
      field,
      start: () =>
        hub.user.click(
          within(dialog).getByRole("button", { name: "Start Chat" }),
        ),
    };
  }

  const WORKTREE = /Attach isolated Git worktree/i;

  it("offers a worktree only for a chat about a product, project, or ticket", async () => {
    const { dialog, field, user } = await openNewChat();
    const why =
      /Select a Product, Project, or Ticket scope to attach an isolated Git worktree/i;
    expect(field(WORKTREE)).toBeDisabled();
    expect(within(dialog).getByText(why)).toBeInTheDocument();

    await user.selectOptions(field("Scope"), "project");
    expect(field(WORKTREE)).toBeEnabled();
    expect(within(dialog).queryByText(why)).toBeNull();
  });

  it("asks for the project and the repository before it starts a chat", async () => {
    const { client, dialog, field, start, user } = await openNewChat();
    await user.selectOptions(field("Scope"), "project");
    await start();
    expect(
      await within(dialog).findByText(/Select a Project/i),
    ).toBeInTheDocument();

    await user.selectOptions(field("Project"), "proj_1");
    await user.click(field(WORKTREE));
    await start();
    expect(
      await within(dialog).findByText(/Enter a repository/i),
    ).toBeInTheDocument();
    expect(client.createChatSession).not.toHaveBeenCalled();
  });

  it("suggests the repositories of the project's product", async () => {
    const { field, user } = await openNewChat();
    await user.selectOptions(field("Scope"), "project");
    await user.selectOptions(field("Project"), "proj_1");
    await user.click(field(WORKTREE));
    const { list } = field<HTMLInputElement>("Repository");
    expect(Array.from(list!.options, (option) => option.value)).toEqual([
      "acme/dispatch",
    ]);
  });

  it("starts the chat as filled in and is ready for the first message", async () => {
    const { client, field, start, user } = await openNewChat();
    await user.selectOptions(field("Scope"), "project");
    await user.selectOptions(field("Project"), "proj_1");
    await user.type(field("Title (optional)"), "Worktree Feature Chat");
    await user.click(field(WORKTREE));
    await user.type(field("Repository"), "acme/dispatch");
    await user.type(field("Base Branch (optional)"), "release/v1");
    await user.selectOptions(
      field(/Session Autonomy Step-Down/i),
      "plan_read_only",
    );
    await start();

    await waitFor(() =>
      expect(client.createChatSession).toHaveBeenCalledWith(
        expect.objectContaining({
          agent_id: "agent_codex",
          scope_kind: "project",
          product_id: "prod_core",
          project_id: "proj_1",
          title: "Worktree Feature Chat",
          repository: "acme/dispatch",
          base_ref: "release/v1",
          autonomy_override: "plan_read_only",
        }),
      ),
    );
    await screen.findByRole("heading", { name: "Worktree Feature Chat" });
    await waitFor(() =>
      expect(screen.getByLabelText("Message Codex Builder")).toHaveFocus(),
    );
  });
});

describe("Chat thread transcript", () => {
  it("renders safe links and drops unsafe ones", async () => {
    const { transcript } = await openThread();
    expect(
      await within(transcript).findByRole("link", { name: "docs" }),
    ).toHaveAttribute("href", "https://example.org/auth");
    expect(within(transcript).getByText(/ignore/)).toHaveTextContent("bad");
    expect(within(transcript).queryByRole("link", { name: "bad" })).toBeNull();
  });

  it("loads the latest messages and turns, without the deltas they came from", async () => {
    const { client } = await openThread();
    await waitFor(() => expect(client.listChatEvents).toHaveBeenCalled());
    expect(client.getChatSession).toHaveBeenCalledWith(
      "chat_attn_1",
      expect.objectContaining({ limit: 30 }),
    );
    expect(client.listChatTurns).toHaveBeenCalledWith(
      "chat_attn_1",
      expect.objectContaining({ limit: 30 }),
    );
    expect(client.listChatEvents).toHaveBeenCalledWith(
      "chat_attn_1",
      expect.objectContaining({ excludeDeltas: true }),
      expect.anything(),
    );
  });

  it("adds earlier messages on request, until there are none", async () => {
    const mock = createChatHubMockClient();
    const messages = Array.from(
      { length: 35 },
      (_, i): AgentChatMessageItem => ({
        id: `msg_many_${i + 1}`,
        session_id: "chat_pinned_2",
        seq: i + 1,
        role: i % 2 === 0 ? "owner" : "agent",
        content: `Paginated message #${i + 1}`,
        status: "completed",
        created_at: mock.nowIso,
      }),
    );
    const { sessions } = await mock.client.listChatSessions();
    vi.mocked(mock.client.getChatSession).mockImplementation(
      async (sessionId, options) => {
        const { beforeSeq = Infinity, limit = 30 } =
          typeof options === "object" && options ? options : {};
        const older = messages.filter(({ seq }) => seq < beforeSeq);
        const page = older.slice(-limit);
        return {
          session: sessions.find(({ id }) => id === sessionId)!,
          messages: page,
          has_more: older.length > page.length,
          oldest_seq: page[0]?.seq,
        };
      },
    );
    const { client, transcript, user } = await openThread("chat_pinned_2", mock);
    const shown = () =>
      within(transcript)
        .queryAllByText(/^Paginated message #/)
        .map((el) => Number(el.textContent!.split("#")[1]));
    const range = (from: number, to: number) =>
      Array.from({ length: to - from + 1 }, (_, i) => from + i);
    await waitFor(() => expect(shown()).toEqual(range(6, 35)));

    await user.click(
      within(transcript).getByRole("button", { name: "Load earlier messages" }),
    );
    await waitFor(() => expect(shown()).toEqual(range(1, 35)));
    expect(client.getChatSession).toHaveBeenCalledWith(
      "chat_pinned_2",
      expect.objectContaining({ limit: 30, beforeSeq: 6 }),
    );
    expect(
      within(transcript).queryByRole("button", {
        name: "Load earlier messages",
      }),
    ).toBeNull();
  });

  it("offers the way back down once scrolled up", async () => {
    const { thread, transcript, user } = await openThread();
    await within(transcript).findByRole("link", { name: "docs" });
    Object.defineProperties(transcript, {
      scrollHeight: { configurable: true, value: 1200 },
      clientHeight: { configurable: true, value: 400 },
    });
    transcript.scrollTop = 100;
    fireEvent.scroll(transcript);
    await user.click(
      await within(thread).findByRole("button", { name: /Jump to bottom/i }),
    );
    expect(transcript.scrollTop).toBe(1200);
    expect(
      within(thread).queryByRole("button", { name: /Jump to bottom/i }),
    ).toBeNull();
  });

  it("shows what a turn's checkpoint changed", async () => {
    const { thread, user } = await openThread();
    await user.click(
      await within(thread).findByRole("button", { name: "View Diff" }),
    );
    const diff = await within(thread).findByRole("region", {
      name: "Checkpoint diff viewer",
    });
    expect(
      await within(diff).findByText(/1 file changed, 2 insertions/),
    ).toBeInTheDocument();
    expect(within(diff).getByText("Redacted")).toBeInTheDocument();
    expect(within(diff).getByText("+const strict = true;")).toBeInTheDocument();

    await user.click(within(diff).getByRole("button", { name: "Close Diff" }));
    expect(diff).not.toBeInTheDocument();
  });

  it("rolls back to a checkpoint once confirmed, over the same stream", async () => {
    const { client, thread, user } = await openThread();
    await user.click(
      await within(thread).findByRole("button", { name: "Rollback" }),
    );
    const confirm = within(thread).getByRole("alertdialog", {
      name: "Confirm checkpoint rollback",
    });
    expect(client.rollbackChatCheckpoint).not.toHaveBeenCalled();
    await user.click(
      within(confirm).getByRole("button", { name: "Confirm Rollback" }),
    );
    await waitFor(() =>
      expect(client.rollbackChatCheckpoint).toHaveBeenCalledWith(
        "chat_attn_1",
        "turn_cp_1",
        { orgId: undefined },
      ),
    );
    expect(
      await within(thread).findByText(/Restored checkpoint/i),
    ).toBeInTheDocument();
    expect(client.openChatSessionStream).toHaveBeenCalledTimes(1);
  });
});

describe("Chat live turns", () => {
  it("sends with Enter and shows the thread as running", async () => {
    const opened = await openThread();
    await startTurn(opened);
    expect(opened.client.createChatTurn).toHaveBeenCalledWith(
      "chat_attn_1",
      { content: "Run test suite", mode: "send" },
      { orgId: undefined },
    );
    expect(
      await within(
        threadRow(opened.threads, "Live Build & Review"),
      ).findByLabelText("In progress"),
    ).toBeInTheDocument();
  });

  it("joins streamed text without marking the thread read for every piece of it", async () => {
    const opened = await openThread();
    await waitFor(() =>
      expect(opened.client.markChatSessionRead).toHaveBeenCalledTimes(1),
    );
    await startTurn(opened);
    const readBefore = vi.mocked(opened.client.markChatSessionRead).mock.calls
      .length;

    streamTurn(opened, LIVE_TURN, [
      [3, "delta_text", { delta: "Running " }],
      [4, "delta_text", { delta: "unit " }],
      [5, "delta_text", { delta: "tests..." }],
    ]);
    expect(
      await within(opened.transcript).findByText("Running unit tests..."),
    ).toBeInTheDocument();
    expect(opened.client.markChatSessionRead).toHaveBeenCalledTimes(readBefore);
  });

  it("folds tool calls into one line that opens to their output", async () => {
    const opened = await openThread();
    const { transcript, user } = opened;
    await startTurn(opened);
    streamTurn(opened, LIVE_TURN, [
      [
        3,
        "tool_call_started",
        {
          call_id: "call_1",
          tool_name: "run_shell",
          summary: "cargo test --workspace",
        },
      ],
      [
        4,
        "tool_call_completed",
        {
          call_id: "call_1",
          tool_name: "run_shell",
          succeeded: true,
          summary: "42 passed, 0 failed",
        },
      ],
    ]);

    const work = await within(transcript).findByRole("button", {
      name: /Working · 1 tool call/,
    });
    expect(work).toHaveAttribute("aria-expanded", "false");
    expect(within(transcript).queryByText("Command")).toBeNull();
    await user.click(work);
    expect(work).toHaveAttribute("aria-expanded", "true");
    expect(within(transcript).getByText("Command")).toBeInTheDocument();

    await user.click(within(transcript).getByRole("button", { name: "Details" }));
    expect(
      within(transcript).getByText("cargo test --workspace"),
    ).toBeInTheDocument();
    expect(
      within(transcript).getByText("42 passed, 0 failed"),
    ).toBeInTheDocument();
  });

  it("steers the running turn", async () => {
    const opened = await openThread();
    await startTurn(opened);
    await opened.user.type(composerOf(opened), "Focus on auth tests only");
    await opened.user.click(
      within(opened.thread).getByRole("button", { name: "Steer" }),
    );
    await waitFor(() =>
      expect(opened.client.steerChatTurn).toHaveBeenCalledWith(
        "chat_attn_1",
        LIVE_TURN,
        { content: "Focus on auth tests only" },
        { orgId: undefined },
      ),
    );
    expect(composerOf(opened)).toHaveValue("");
  });

  it("queues a message behind the running turn", async () => {
    const opened = await openThread();
    await startTurn(opened);
    await opened.user.type(composerOf(opened), "Then summarize results");
    await opened.user.click(
      within(opened.thread).getByRole("button", { name: "Queue" }),
    );
    await waitFor(() =>
      expect(opened.client.createChatTurn).toHaveBeenLastCalledWith(
        "chat_attn_1",
        { content: "Then summarize results", mode: "send" },
        { orgId: undefined },
      ),
    );
    expect(await within(opened.thread).findByText("1 queued")).toBeInTheDocument();
    expect(opened.client.steerChatTurn).not.toHaveBeenCalled();
  });

  it("no longer shows the thread as running once stopped", async () => {
    const opened = await openThread();
    await startTurn(opened);
    const row = threadRow(opened.threads, "Live Build & Review");
    await within(row).findByLabelText("In progress");
    await opened.user.click(
      within(opened.thread).getByRole("button", { name: "Stop" }),
    );
    await waitFor(() =>
      expect(opened.client.interruptChatTurn).toHaveBeenCalledWith(
        "chat_attn_1",
        LIVE_TURN,
        { reason: "Interrupted by operator" },
        { orgId: undefined },
      ),
    );
    await waitFor(() =>
      expect(within(row).queryByLabelText("In progress")).toBeNull(),
    );
  });

  it("keeps the final text while the stored message is still missing", async () => {
    const opened = await openThread();
    await startTurn(opened);
    streamTurn(opened, LIVE_TURN, [
      [3, "delta_text", { delta: "All 42" }],
      [4, "turn_completed", { final_text: "All 42 unit tests passed cleanly." }],
    ]);
    expect(
      await within(opened.transcript).findByText(
        "All 42 unit tests passed cleanly.",
      ),
    ).toBeInTheDocument();
    expect(within(opened.transcript).queryByText("All 42")).toBeNull();
  });

  it("offers to reconnect a stream that gave up", async () => {
    const { activeSessionStreams, client, thread, user } = await openThread();
    act(() =>
      activeSessionStreams.get("chat_attn_1")!.opts.onStateChange?.("error"),
    );
    expect(await within(thread).findByText("Disconnected")).toBeInTheDocument();
    expect(client.openChatSessionStream).toHaveBeenCalledTimes(1);

    await user.click(within(thread).getByRole("button", { name: "Reconnect" }));
    await waitFor(() =>
      expect(client.openChatSessionStream).toHaveBeenCalledTimes(2),
    );
    await waitFor(() =>
      expect(within(thread).queryByText("Disconnected")).toBeNull(),
    );
  });

  it("follows only the open thread, and says when its harness needs setup", async () => {
    const { activeSessionStreams, thread, threads, unmount, user } =
      await openThread();
    const first = activeSessionStreams.get("chat_attn_1")!;
    expect(first.close).not.toHaveBeenCalled();
    expect(within(thread).queryByText(/Open Agent Settings/)).toBeNull();

    await user.click(threadRow(threads, "Architecture Notes"));
    await waitFor(() => expect(first.close).toHaveBeenCalled());
    expect(
      await within(thread).findByText(/Open Agent Settings/),
    ).toBeInTheDocument();

    const second = activeSessionStreams.get("chat_pinned_2")!;
    unmount();
    expect(second.close).toHaveBeenCalled();
  });
});

describe("Chat approvals", () => {
  it.each([
    ["Approve", "", { approve: true, note: undefined }],
    [
      "Reject",
      "Hold until staging passes",
      { approve: false, note: "Hold until staging passes" },
    ],
  ])("can %s an action in the transcript, over the same stream", async (decision, note, body) => {
    const opened = await openThread();
    const { client, transcript, user } = opened;
    await startTurn(opened);
    streamTurn(opened, LIVE_TURN, [
      [
        3,
        "approval_requested",
        {
          decision_card_id: "card_push",
          action: "push_code",
          summary: "Push fix commit to feature branch",
          repository: "acme/dispatch",
        },
      ],
      [
        4,
        "approval_requested",
        {
          decision_card_id: "card_deploy",
          action: "deploy_production",
          summary: "Deploy release to production cluster",
        },
      ],
    ]);
    expect(
      await within(transcript).findByRole("region", {
        name: "Approval request: push code",
      }),
    ).toHaveTextContent("acme/dispatch");

    // Only the card that was decided on is resolved.
    const card = within(transcript).getByRole("region", {
      name: "Approval request: deploy production",
    });
    if (note) {
      await user.type(within(card).getByLabelText(/^Approval note/), note);
    }
    await user.click(within(card).getByRole("button", { name: decision }));
    await waitFor(() =>
      expect(client.resolveChatApproval).toHaveBeenCalledWith(
        "chat_attn_1",
        "card_deploy",
        { ...body, org_id: undefined },
        { orgId: undefined },
      ),
    );
    expect(client.resolveChatApproval).toHaveBeenCalledTimes(1);
    expect(client.openChatSessionStream).toHaveBeenCalledTimes(1);
  });

  it("says once why an action was blocked", async () => {
    const opened = await openThread();
    await startTurn(opened);
    const reason =
      "approval request blocked: missing required product or policy target context";
    streamTurn(opened, LIVE_TURN, [
      [
        3,
        "approval_resolved",
        { approved: false, resolution: "policy_blocked", reason },
      ],
    ]);
    const card = await within(opened.transcript).findByRole("region", {
      name: "Approval request: policy blocked",
    });
    expect(within(card).getByText(reason)).toBeInTheDocument();
    expect(within(card).queryByText(/^Reason:/)).toBeNull();
  });

  /** An approval that was pending before the page opened, in a turn older than the loaded ones. */
  function withPendingApproval() {
    const mock = createChatHubMockClient();
    let pending = 1;
    const withApproval = (session: AgentChatSessionSummary) =>
      session.id === "chat_attn_1"
        ? {
            ...session,
            pending_approval_count: pending,
            needs_attention: pending > 0,
          }
        : session;
    const { getChatSession, listChatSessions, markChatSessionRead } =
      mock.client;
    mock.client.listChatSessions = vi.fn(async (params) => {
      const list = await listChatSessions(params);
      return { ...list, sessions: list.sessions.map(withApproval) };
    });
    mock.client.getChatSession = vi.fn(async (id, options) => {
      const detail = await getChatSession(id, options);
      return { ...detail, session: withApproval(detail.session) };
    });
    mock.client.markChatSessionRead = vi.fn(async (id, body, options) => {
      const { session } = await markChatSessionRead(id, body, options);
      return { session: withApproval(session) };
    });
    mock.client.listChatEvents = vi.fn(async (session_id) => ({
      session_id,
      events:
        session_id === "chat_attn_1"
          ? [
              {
                org_id: "org_demo",
                session_id,
                seq: 1,
                turn_id: "turn_unloaded",
                event_type: "tool_call_started" as const,
                payload: {
                  call_id: "call_old",
                  tool_name: "legacy_hidden_tool",
                  summary: "Ran long ago",
                },
                created_at: mock.nowIso,
              },
              {
                org_id: "org_demo",
                session_id,
                seq: 2,
                turn_id: "turn_pending",
                event_type: "approval_requested" as const,
                payload: {
                  decision_card_id: "card_persist_1",
                  action: "run_tests",
                  summary: "Run local repository tests",
                },
                created_at: mock.nowIso,
              },
            ]
          : [],
      latest_seq: 2,
    }));
    return {
      mock,
      settle: () => {
        pending = 0;
      },
    };
  }

  it("keeps a pending approval in view, but not the other events of unloaded turns", async () => {
    const { mock } = withPendingApproval();
    const { transcript } = await openThread("chat_attn_1", mock);
    expect(
      await within(transcript).findByRole("region", {
        name: "Approval request: run tests",
      }),
    ).toBeInTheDocument();
    expect(within(transcript).queryByText("legacy_hidden_tool")).toBeNull();
    expect(
      within(transcript).queryByRole("button", { name: /Working|Worked/ }),
    ).toBeNull();
  });

  it("asks for input until the approval is resolved, even once the thread is read", async () => {
    const { mock, settle } = withPendingApproval();
    const opened = await openThread("chat_attn_1", mock);
    const { client, threads, transcript, user } = opened;
    const row = threadRow(threads, "Live Build & Review");
    await waitFor(() => expect(client.markChatSessionRead).toHaveBeenCalled());
    expect(within(row).getByText("Needs input")).toBeInTheDocument();

    settle();
    const card = await within(transcript).findByRole("region", {
      name: "Approval request: run tests",
    });
    await user.click(within(card).getByRole("button", { name: "Approve" }));
    await waitFor(() =>
      expect(client.resolveChatApproval).toHaveBeenCalledWith(
        "chat_attn_1",
        "card_persist_1",
        { approve: true, note: undefined, org_id: undefined },
        { orgId: undefined },
      ),
    );
    streamTurn(opened, "turn_pending", [
      [
        3,
        "approval_resolved",
        { decision_card_id: "card_persist_1", approved: true },
      ],
      [4, "turn_completed", { final_text: "Tests passed." }],
    ]);
    announce(opened, {
      session_id: "chat_attn_1",
      kind: "approval_resolved",
      pending_approval_count: 0,
      last_read_seq: 4,
      latest_event_seq: 4,
    });
    await waitFor(() =>
      expect(within(row).queryByText("Needs input")).toBeNull(),
    );
    await waitFor(() => expect(composerOf(opened)).toBeEnabled());
  });
});

describe("Chat context and sub-agents", () => {
  /** A thread whose context is three quarters full and that has one sub-agent at work. */
  function withTelemetry() {
    const mock = createChatHubMockClient();
    let context_usage: ChatContextUsage = {
      used_tokens: 150_000,
      max_tokens: 200_000,
      percent_used: 75,
    };
    const { compactChatSession, getChatSession } = mock.client;
    mock.client.getChatSession = vi.fn(async (id, options) => ({
      ...(await getChatSession(id, options)),
      context_usage,
      sub_agents: [
        {
          id: "sa_explorer",
          role: "Codebase Researcher",
          status: "running" as const,
          summary: "Inspecting chat engine",
          started_at: mock.nowIso,
        },
      ],
    }));
    mock.client.compactChatSession = vi.fn(async (id, options) => {
      const result = await compactChatSession(id, options);
      context_usage = result.context_usage;
      return result;
    });
    return mock;
  }

  it("shows how full the context is, before and after /compact", async () => {
    const opened = await openThread("chat_attn_1", withTelemetry());
    const { client, thread, user } = opened;
    expect(
      await within(thread).findByLabelText("Context window 75% · 150k / 200k"),
    ).toBeInTheDocument();

    await waitFor(() => expect(composerOf(opened)).toBeEnabled());
    await user.type(composerOf(opened), "/comp");
    await within(thread).findByRole("option", { name: /^\/compact/ });
    await user.keyboard("{Enter}");
    await waitFor(() =>
      expect(client.compactChatSession).toHaveBeenCalledWith("chat_attn_1", {
        orgId: undefined,
      }),
    );
    expect(
      await within(thread).findByLabelText("Context window 9% · 18k / 200k"),
    ).toBeInTheDocument();
  });

  it("lists sub-agents and opens the details of one", async () => {
    const { thread, user } = await openThread("chat_attn_1", withTelemetry());
    const toggle = await within(thread).findByRole("button", {
      name: /Sub-agents \(1\)/,
    });
    expect(toggle).toHaveAttribute("aria-expanded", "false");
    await user.click(toggle);
    expect(toggle).toHaveAttribute("aria-expanded", "true");

    const agent = within(thread).getByRole("button", {
      name: /Codebase Researcher/,
    });
    expect(agent).toHaveAttribute("aria-haspopup", "dialog");
    await user.click(agent);
    const details = screen.getByRole("dialog", { name: "Codebase Researcher" });
    for (const text of [
      "sa_explorer",
      "Inspecting chat engine",
      "Session model",
      "gpt-5-codex",
      "Codex",
      "Awaiting output…",
    ]) {
      expect(within(details).getByText(text)).toBeInTheDocument();
    }
    await user.keyboard("{Escape}");
    expect(details).not.toBeInTheDocument();
  });

  it("follows a sub-agent that starts after the thread was read", async () => {
    const opened = await openThread("chat_attn_1", withTelemetry());
    const { client, thread, user } = opened;
    await waitFor(() => expect(client.markChatSessionRead).toHaveBeenCalled());
    await user.click(
      await within(thread).findByRole("button", { name: /Sub-agents \(1\)/ }),
    );
    const update = (seq: number, status: string, summary: string) =>
      streamTurn(opened, "turn_cp_1", [
        [
          seq,
          "sub_agent_updated",
          {
            sub_agent_id: "sa_live_2",
            role: "Security Auditor",
            status,
            summary,
          },
        ],
      ]);

    update(3, "running", "Checking CSRF headers");
    expect(
      await within(thread).findByRole("button", { name: /Sub-agents \(2\)/ }),
    ).toBeInTheDocument();
    await user.click(
      within(thread).getByRole("button", { name: /Security Auditor/ }),
    );
    const details = screen.getByRole("dialog", { name: "Security Auditor" });
    expect(
      within(details).getByText("Checking CSRF headers"),
    ).toBeInTheDocument();

    // The result joins the task it was given instead of replacing it.
    update(4, "completed", "Headers verified");
    expect(
      await within(details).findByText("Headers verified"),
    ).toBeInTheDocument();
    expect(
      within(details).getByText("Checking CSRF headers"),
    ).toBeInTheDocument();
  });
});

describe("Chat commands and skills", () => {
  const palette = ({ thread }: Pick<OpenThread, "thread">) =>
    within(thread).queryByRole("listbox", { name: "Slash commands and skills" });

  it("filters while typing and inserts the chosen skill", async () => {
    const opened = await openThread();
    const { client, thread, user } = opened;
    expect(client.listChatSkills).toHaveBeenCalledWith(
      expect.objectContaining({ sessionId: "chat_attn_1" }),
    );
    await waitFor(() => expect(composerOf(opened)).toBeEnabled());
    await user.type(composerOf(opened), "/code");
    expect(
      await within(thread).findByRole("option", { name: /^\/code-review/ }),
    ).toHaveAttribute("aria-selected", "true");
    expect(within(thread).getAllByRole("option")).toHaveLength(1);
    await user.keyboard("{Enter}");
    expect(composerOf(opened)).toHaveValue("/code-review ");
    expect(client.createChatTurn).not.toHaveBeenCalled();
  });

  it("opens and closes from the Commands button", async () => {
    const opened = await openThread();
    const button = within(opened.thread).getByRole("button", {
      name: "Commands and skills",
    });
    await waitFor(() => expect(button).toBeEnabled());
    await opened.user.click(button);
    expect(button).toHaveAttribute("aria-expanded", "true");
    await waitFor(() =>
      expect(within(palette(opened)!).getAllByRole("option")).toHaveLength(4),
    );
    await opened.user.click(button);
    expect(button).toHaveAttribute("aria-expanded", "false");
    expect(palette(opened)).toBeNull();
  });

  it("gives way to an ordinary message, which Enter then sends", async () => {
    const opened = await openThread();
    const { client, thread, user } = opened;
    await waitFor(() => expect(composerOf(opened)).toBeEnabled());
    await user.click(
      within(thread).getByRole("button", { name: "Commands and skills" }),
    );
    expect(palette(opened)).toBeInTheDocument();
    await user.type(composerOf(opened), "Normal follow-up message");
    expect(palette(opened)).toBeNull();
    await user.keyboard("{Enter}");
    await waitFor(() =>
      expect(client.createChatTurn).toHaveBeenCalledWith(
        "chat_attn_1",
        { content: "Normal follow-up message", mode: "send" },
        { orgId: undefined },
      ),
    );
  });
});

describe("Chat composer and dock", () => {
  it("keeps turn status and Stop inside the composer, and offers Steer and Queue only once there is text", async () => {
    const opened = await openThread();
    const { client, user } = opened;
    const composer = composerOf(opened);
    /** The composer's own buttons, in order. */
    const actions = () =>
      Array.from(composer.form!.elements)
        .filter((el) => el instanceof HTMLButtonElement)
        .map((el) => el.textContent);
    const inComposer = within(composer.form!);
    const tools = ["/Commands", "Compact"];

    // Idle: Send as usual, no turn status.
    await waitFor(() => expect(composer).toBeEnabled());
    expect(actions()).toEqual([...tools, "Send"]);
    expect(inComposer.getByRole("button", { name: "Send" })).toBeDisabled();
    expect(inComposer.queryByRole("status")).toBeNull();

    // Running with an empty composer: only Stop, beside the turn's status.
    await user.type(composer, "Run test suite{Enter}");
    const stop = await inComposer.findByRole("button", { name: "Stop" });
    // It is the only one in the thread: the transcript has none of its own.
    expect(within(opened.thread).getByRole("button", { name: "Stop" })).toBe(
      stop,
    );
    expect(inComposer.getByRole("status")).toHaveTextContent("Running");
    expect(actions()).toEqual([...tools, "Stop"]);

    // Whitespace is nothing to send; text reveals both, left of Stop.
    await user.type(composer, "  ");
    expect(actions()).toEqual([...tools, "Stop"]);
    await user.type(composer, "Then summarize");
    expect(actions()).toEqual([...tools, "Steer", "Queue", "Stop"]);
    expect(inComposer.getByRole("button", { name: "Queue" })).toHaveAttribute(
      "type",
      "submit",
    );
    expect(stop).toHaveAttribute("type", "button");

    // Enter queues the follow-up and returns to Stop alone.
    await user.type(composer, "{Enter}");
    await waitFor(() => {
      expect(client.createChatTurn).toHaveBeenLastCalledWith(
        "chat_attn_1",
        { content: "Then summarize", mode: "send" },
        { orgId: undefined },
      );
    });
    expect(await inComposer.findByText("1 queued")).toBeInTheDocument();
    expect(actions()).toEqual([...tools, "Stop"]);
    expect(client.interruptChatTurn).not.toHaveBeenCalled();

    // Stop interrupts the running turn, not the follow-up queued behind it.
    await user.click(
      within(opened.thread).getByRole("button", { name: "Stop" }),
    );
    await waitFor(() => expect(client.interruptChatTurn).toHaveBeenCalled());
    expect(
      vi
        .mocked(client.interruptChatTurn)
        .mock.calls.map(([sessionId, turnId]) => [sessionId, turnId]),
    ).toEqual([["chat_attn_1", LIVE_TURN]]);
  });

  it("hides Steer while a turn runs on a harness that cannot be steered", async () => {
    const user = userEvent.setup();
    const mock = createChatHubMockClient();
    const { providers } = await mock.client.listChatProviders();
    vi.mocked(mock.client.listChatProviders).mockResolvedValue({
      providers: providers.map((provider) => ({
        ...provider,
        capabilities: { ...provider.capabilities, supports_steer: false },
      })),
    });
    render(
      <App
        apiClient={mock.client}
        history={createMemoryHistory({
          initialEntries: ["/chat?session=chat_attn_1"],
        })}
      />,
    );
    const composer = await screen.findByLabelText("Message Codex Builder");
    await waitFor(() => expect(composer).toBeEnabled());
    await user.type(composer, "Run test suite{Enter}");
    await screen.findByRole("button", { name: "Stop" });
    await user.type(composer, "Then summarize");
    expect(screen.getByRole("button", { name: "Queue" })).toBeEnabled();
    expect(screen.queryByRole("button", { name: "Steer" })).toBeNull();
  });

  it("renames in the header, keeping the edit when Rename is pressed again", async () => {
    const { client, thread, user } = await openThread();
    const rename = within(
      within(thread).getByRole("group", { name: "Chat actions" }),
    ).getByRole("button", { name: "Rename" });
    await waitFor(() => expect(rename).toBeEnabled());
    await user.click(rename);
    const input = within(thread).getByLabelText("Rename chat session");
    expect(input).toHaveFocus();
    await user.clear(input);
    await user.type(input, "Auth review");

    await user.click(rename);
    expect(input).toHaveFocus();
    expect(input).toHaveValue("Auth review");
    await user.keyboard("{Enter}");
    await waitFor(() =>
      expect(client.updateChatSession).toHaveBeenCalledWith(
        "chat_attn_1",
        expect.objectContaining({ title: "Auth review" }),
        expect.anything(),
      ),
    );
    expect(
      await within(thread).findByRole("heading", { name: "Auth review" }),
    ).toBeInTheDocument();
  });

  it("pins, snoozes, and archives from the dock, whose buttons then undo it", async () => {
    const { client, thread, user } = await openThread();
    const dock = within(thread).getByRole("group", { name: "Chat actions" });
    const press = async (name: string) =>
      user.click(await within(dock).findByRole("button", { name }));
    const expectUpdate = (change: object) =>
      waitFor(() =>
        expect(client.updateChatSession).toHaveBeenLastCalledWith(
          "chat_attn_1",
          expect.objectContaining(change),
          expect.anything(),
        ),
      );
    // One place for each action: the dock, and not the header too.
    for (const name of ["Rename", "Unpin", "Snooze", "Archive"]) {
      expect(within(thread).getByRole("button", { name })).toBe(
        within(dock).getByRole("button", { name }),
      );
    }

    await press("Unpin");
    await expectUpdate({ pinned: false });
    expect(
      await within(dock).findByRole("button", { name: "Pin" }),
    ).toBeInTheDocument();

    await press("Snooze");
    await user.click(
      within(
        within(dock).getByRole("menu", { name: "Snooze thread" }),
      ).getByRole("menuitem", { name: "1 hour" }),
    );
    await expectUpdate({ snoozed_until: expect.any(String) });
    expect(
      await within(dock).findByRole("button", { name: "Snoozed" }),
    ).toBeInTheDocument();

    await press("Archive");
    await expectUpdate({ status: "archived" });
    await press("Restore");
    await expectUpdate({ status: "active" });
  });

  it("directs a missing CLI to the affected agent on its assigned host", async () => {
    const mock = createChatHubMockClient();
    const roster = await mock.client.listAgentsAndTeams();
    vi.mocked(mock.client.listAgentsAndTeams).mockResolvedValue({
      ...roster,
      agents: roster.agents.map((agent) => ({
        ...agent,
        host_name: "Worker Node",
        harness_auth_status: "binary_missing",
      })),
    });
    const history = createMemoryHistory({
      initialEntries: ["/chat?session=chat_attn_1"],
    });
    render(<App apiClient={mock.client} history={history} />);
    const notice = await screen.findByText(/Harness CLI not found/);
    expect(notice).toHaveTextContent("Codex on Worker Node");
    await userEvent.click(
      screen.getByRole("button", { name: "Open Agent Settings" }),
    );
    await waitFor(() =>
      expect(history.location.search).toContain("configure=agent_codex"),
    );
  });
});

describe("Chat tool cards", () => {
  const completed = (call_id: string, tool_name: string, summary?: string) => ({
    call_id,
    tool_name,
    succeeded: true,
    summary,
  });

  it("shows nothing for a turn with only the harness's own message wrappers", async () => {
    const opened = await openThread();
    streamTurn(opened, "turn_wrappers_only", [
      [
        20,
        "tool_call_started",
        { call_id: "wrap_u1", tool_name: "userMessage", summary: "Wrapped ask" },
      ],
      [
        21,
        "tool_call_completed",
        completed("wrap_a1", "agentMessage", "Wrapped answer"),
      ],
      [22, "delta_text", { delta: "Plain reply." }],
    ]);
    const { transcript } = opened;
    await within(transcript).findByText("Plain reply.");
    expect(
      within(transcript).queryByRole("button", { name: /Worked|Working/ }),
    ).toBeNull();
    expect(within(transcript).queryByText(/^Wrapped/)).toBeNull();
  });

  it("counts and names real tools and reasoning", async () => {
    const opened = await openThread();
    const { transcript, user } = opened;
    streamTurn(opened, "turn_real_work", [
      [
        22,
        "tool_call_completed",
        completed("wrap_ignored", "userMessage", "Wrapped ask"),
      ],
      [
        23,
        "tool_call_completed",
        completed(
          "reason_1",
          "reasoning",
          "Analyzing API contract before updating handler",
        ),
      ],
      [24, "tool_call_completed", completed("cmd_1", "commandExecution", "pnpm test")],
      [
        25,
        "tool_call_completed",
        completed("edit_1", "fileChange", "src/app.ts (+4 -1)"),
      ],
    ]);
    await user.click(
      await within(transcript).findByRole("button", {
        name: /Worked · 2 tool calls · 1 reasoning/,
      }),
    );

    // One card for each, in the order they ran, and none for the wrapper.
    expect(
      within(transcript)
        .getAllByText(/^(Reasoning|Command|File Edit)$/)
        .map((name) => name.textContent),
    ).toEqual(["Reasoning", "Command", "File Edit"]);
    const details = within(transcript).getAllByRole("button", {
      name: "Details",
    });
    expect(details).toHaveLength(3);
    expect(within(transcript).queryByText("Wrapped ask")).toBeNull();

    await user.click(details[1]!);
    expect(details[1]).toHaveAttribute("aria-expanded", "true");
    expect(within(transcript).getByText("pnpm test")).toBeInTheDocument();
  });
});

describe("accessible names", () => {
  it("names each message after its speaker, and the thread filters", async () => {
    const session = makeChatSession({ agent_name: "Ada Builder" });
    const message = (
      seq: number,
      role: AgentChatMessageItem["role"],
      content: string,
    ): AgentChatMessageItem => ({
      id: `msg_${seq}`,
      session_id: session.id,
      seq,
      role,
      content,
      status: "completed",
      created_at: NOW,
    });
    const { client } = createFakeWorkspace(
      { chatSessions: [session] },
      {
        getChatSession: async () => ({
          session,
          messages: [
            message(1, "owner", "Is it ready?"),
            message(2, "agent", "It is."),
            message(3, "system", "The chat was compacted."),
          ],
        }),
      },
    );
    const { user } = renderApp(`/chat?session=${session.id}`, client);

    for (const [name, content] of [
      ["You message", "Is it ready?"],
      ["Ada Builder message", "It is."],
      ["System message", "The chat was compacted."],
    ] as const) {
      expect(
        within(await screen.findByRole("article", { name })).getByText(content),
      ).toBeVisible();
    }

    await user.click(screen.getByRole("button", { name: "Filter threads" }));
    const dialog = screen.getByRole("dialog", { name: "Thread filters" });
    const filters = within(dialog).getByRole("group", {
      name: "Filter threads",
    });
    expect(
      within(filters).getByRole("combobox", { name: "Filter by Agent" }),
    ).toBeVisible();
    // A landmark inside the dialog would be one more stop on the way to the threads.
    expect(within(dialog).queryByRole("region")).toBeNull();
  });
});

describe("Chat Hub when the threads could not be loaded", () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  /** Opens the hub with its list, and the one behind the badge, refused. */
  async function openRefused(status: number) {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    const workspace = createFakeWorkspace({
      chatSessions: [makeChatSession({ title: "Plan the rollout" })],
    });
    const { client, chatStream } = workspace;
    const listSessions = client.listChatSessions.getMockImplementation()!;
    client.listChatSessions.mockRejectedValue(
      apiError(status, "The store is offline."),
    );
    renderApp("/chat", client);
    const hub = await screen.findByRole("complementary", {
      name: "Chat threads hub",
    });
    expect(await within(hub).findByRole("alert")).toHaveTextContent(
      "The store is offline.",
    );
    await waitFor(() => expect(chatStream.openCount()).toBe(1));
    return {
      ...workspace,
      repair: () => client.listChatSessions.mockImplementation(listSessions),
      expectThreads: () => {
        expect(
          within(hub).getByRole("button", { name: /^Plan the rollout/ }),
        ).toBeInTheDocument();
        expect(within(hub).queryByRole("alert")).toBeNull();
      },
    };
  }

  it.each([
    ["opens", ["open"], 401],
    ["opens", ["open"], 503],
    ["reconnects", ["reconnecting", "open"], 503],
  ] as const)(
    "loads them once the live stream %s (%#)",
    async (_event, states, status) => {
      const { chatStream, repair, expectThreads } = await openRefused(status);
      repair();
      chatStream.setState(...states);
      await act(() => vi.advanceTimersByTimeAsync(1_000));
      expectThreads();
    },
  );

  it("loads them by itself once the server has recovered", async () => {
    const { client, chatStream, repair, expectThreads } =
      await openRefused(503);
    // The stream is back before the store is.
    chatStream.setState("open");
    await act(() => vi.advanceTimersByTimeAsync(1_000));
    repair();
    await act(() => vi.advanceTimersByTimeAsync(20_000));
    expectThreads();

    client.listChatSessions.mockClear();
    await act(() => vi.advanceTimersByTimeAsync(60_000));
    expect(client.listChatSessions).not.toHaveBeenCalled();
  });
});

describe("Chat Hub when a refresh fails", () => {
  it("keeps the threads, and Retry brings them up to date", async () => {
    const { client, state, chatStream } = createFakeWorkspace({
      chatSessions: [makeChatSession({ title: "Plan the rollout" })],
    });
    const { user } = renderApp("/chat", client);
    const hub = await screen.findByRole("complementary", {
      name: "Chat threads hub",
    });
    const row = (name: RegExp) => within(hub).queryByRole("button", { name });
    await waitFor(() => expect(row(/^Plan the rollout/)).toBeInTheDocument());
    await waitFor(() => expect(chatStream.openCount()).toBe(1));

    client.listChatSessions.mockRejectedValue(
      apiError(503, "The store is offline."),
    );
    chatStream.emit(makeChatEvent({ kind: "session_updated" }));
    const alert = await within(hub).findByRole("alert");
    expect(alert).toHaveTextContent(
      "Unable to refresh threads: The store is offline.",
    );
    expect(row(/^Plan the rollout/)).toBeInTheDocument();
    expect(chatStream.openCount()).toBe(1);

    state.chatSessions = [makeChatSession({ title: "Ship the rollout" })];
    client.listChatSessions.mockImplementation(async () => ({
      sessions: state.chatSessions,
    }));
    await user.click(within(alert).getByRole("button", { name: "Retry" }));
    await waitFor(() => expect(row(/^Ship the rollout/)).toBeInTheDocument());
    expect(within(hub).queryByRole("alert")).toBeNull();
  });

  it("stays visible when a thread is renamed afterwards", async () => {
    const thread = makeChatSession();
    const { client, chatStream } = createFakeWorkspace(
      { chatSessions: [thread] },
      { updateChatSession: async () => ({ ...thread, title: "Ship it" }) },
    );
    const { user } = renderApp("/chat", client);
    const hub = await screen.findByRole("complementary", {
      name: "Chat threads hub",
    });
    const actions = await within(hub).findByRole("button", {
      name: /^Thread actions for /,
    });
    await waitFor(() => expect(chatStream.openCount()).toBe(1));
    client.listChatSessions.mockRejectedValue(
      apiError(503, "The store is offline."),
    );
    chatStream.emit(makeChatEvent({ kind: "session_updated" }));
    const alert = await within(hub).findByRole("alert");

    // No refetch may bring back an alert that the new title took away.
    client.listChatSessions.mockReturnValue(new Promise(() => {}));
    await user.click(actions);
    await user.click(await screen.findByRole("menuitem", { name: "Rename" }));
    await user.type(
      within(hub).getByLabelText(`Rename thread ${thread.title}`),
      "!{Enter}",
    );
    expect(
      await within(hub).findByRole("button", { name: /^Ship it/ }),
    ).toBeInTheDocument();
    expect(alert).toBeInTheDocument();
  });

  it("stays visible when a thread is started afterwards, until a refresh succeeds", async () => {
    const thread = makeChatSession();
    const created = makeChatSession({ id: "chat_new", title: "Release notes" });
    const { client, chatStream } = createFakeWorkspace(
      { chatSessions: [thread] },
      {
        createChatSession: async () => ({ session: created, messages: [] }),
        getChatSession: async (id) => ({
          session: id === created.id ? created : thread,
          messages: [],
        }),
      },
    );
    const { user } = renderApp("/chat", client);
    const hub = await screen.findByRole("complementary", {
      name: "Chat threads hub",
    });
    const row = (name: RegExp) => within(hub).findByRole("button", { name });
    await row(/^Plan the rollout/);
    await waitFor(() => expect(chatStream.openCount()).toBe(1));
    client.listChatSessions.mockRejectedValue(
      apiError(503, "The store is offline."),
    );
    chatStream.emit(makeChatEvent({ kind: "session_updated" }));
    const alert = await within(hub).findByRole("alert");
    const error = "Unable to refresh threads: The store is offline.";
    expect(alert).toHaveTextContent(error);

    // No refetch may bring back an alert that the new thread took away.
    const refresh =
      createDeferred<
        Awaited<ReturnType<DispatchApiClient["listChatSessions"]>>
      >();
    client.listChatSessions.mockReturnValue(refresh.promise);
    await user.click(within(hub).getByRole("button", { name: "New Chat" }));
    const dialog = await screen.findByRole("dialog", {
      name: "New Agent Chat Thread",
    });
    await user.click(
      within(dialog).getByRole("button", { name: "Start Chat" }),
    );
    expect(await row(/^Release notes/)).toBeInTheDocument();
    expect(await row(/^Plan the rollout/)).toBeInTheDocument();
    expect(within(hub).getByRole("alert")).toBe(alert);
    expect(alert).toHaveTextContent(error);

    refresh.resolve({ org_id: thread.org_id, sessions: [created, thread] });
    await waitFor(() => expect(within(hub).queryByRole("alert")).toBeNull());
    expect(await row(/^Release notes/)).toBeInTheDocument();
  });

  it.each(["opening the thread", "its Mark Read action"])(
    "stays visible when a read receipt from %s arrives afterwards",
    async (source) => {
      const unread = makeChatSession({
        last_read_seq: 1,
        latest_event_seq: 3,
        unread_count: 2,
      });
      const read = { ...unread, last_read_seq: 3, unread_count: 0 };
      const receipt =
        createDeferred<
          Awaited<ReturnType<DispatchApiClient["markChatSessionRead"]>>
        >();
      const sessionStream = createStreamController<
        AgentChatEventItem,
        ChatSessionStreamOptions
      >();
      const { client, state } = createFakeWorkspace(
        { chatSessions: [unread] },
        {
          markChatSessionRead: () => receipt.promise,
          openChatSessionStream: (_id, options) => sessionStream.open(options),
        },
      );
      const { user } = renderApp("/chat", client);
      const hub = await screen.findByRole("complementary", {
        name: "Chat threads hub",
      });
      const row = await within(hub).findByRole("button", {
        name: /^Plan the rollout/,
      });
      expect(within(hub).getByText("Unread")).toBeInTheDocument();
      // The first thread is open from the start, but only a click also marks it read.
      if (source === "opening the thread") {
        await user.click(row);
      } else {
        await user.click(
          within(hub).getByRole("button", { name: /^Thread actions for / }),
        );
        await user.click(
          await screen.findByRole("menuitem", { name: "Mark Read" }),
        );
      }
      await waitFor(() =>
        expect(client.markChatSessionRead).toHaveBeenCalledOnce(),
      );
      await waitFor(() => expect(sessionStream.openCount()).toBe(1));

      const loadSessions = client.listChatSessions.getMockImplementation()!;
      const loadSession = client.getChatSession.getMockImplementation()!;
      const offline = apiError(503, "The store is offline.");
      client.listChatSessions.mockRejectedValue(offline);
      client.getChatSession.mockRejectedValue(offline);
      sessionStream.emit({
        org_id: unread.org_id,
        session_id: unread.id,
        seq: 3,
        event_type: "checkpoint_created",
        payload: {},
        created_at: NOW,
      });
      const threadsError = "Unable to refresh threads: The store is offline.";
      const chatError = "Unable to refresh this chat: The store is offline.";
      const banner = (text: string) =>
        screen
          .queryAllByRole("alert")
          .find((alert) => alert.textContent?.includes(text));
      await waitFor(() => {
        expect(banner(threadsError)).toBeDefined();
        expect(banner(chatError)).toBeDefined();
      });

      // No refetch may bring back a banner that the receipt took away.
      client.listChatSessions.mockReturnValue(new Promise(() => {}));
      client.getChatSession.mockReturnValue(new Promise(() => {}));
      receipt.resolve({ session: read });
      await waitFor(() =>
        expect(within(hub).queryByText("Unread")).toBeNull(),
      );
      expect(banner(threadsError)).toBeDefined();
      expect(banner(chatError)).toBeDefined();

      if (source !== "opening the thread") return;
      state.chatSessions = [read];
      client.listChatSessions.mockImplementation(loadSessions);
      client.getChatSession.mockImplementation(loadSession);
      for (const text of [chatError, threadsError]) {
        await user.click(
          within(banner(text)!).getByRole("button", { name: "Retry" }),
        );
        await waitFor(() => expect(banner(text)).toBeUndefined());
      }
      expect(within(hub).queryByText("Unread")).toBeNull();
    },
  );
});
