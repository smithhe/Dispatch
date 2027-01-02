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

describe("Unified Chat Hub (/chat) & Live Turn Streaming", () => {
  it("opens only a single global SSE stream, excludes archived unread threads from badge, validates buckets/URL params, and filters by bucket/entity/search", async () => {
    const user = userEvent.setup();
    const mock = createChatHubMockClient();
    // Invalid `?bucket=bogus` falls back safely to "all".
    const history = createMemoryHistory({
      initialEntries: ["/chat?bucket=bogus"],
    });

    const rendered = render(<App apiClient={mock.client} history={history} />);

    // Single global `/api/v1/chat/stream` connection shared between ShellLayout and ChatHubView.
    await waitFor(() => {
      expect(mock.client.openGlobalChatStream).toHaveBeenCalledTimes(1);
    });
    expect(mock.client.openGlobalChatStream).toHaveBeenCalledWith(
      expect.objectContaining({ orgId: "org_demo" }),
    );

    const nav = await screen.findByRole("navigation", {
      name: "Chat workspace sections",
    });
    const chatNavLink = within(nav).getByRole("link", { name: /^Direct/ });

    // Passive initial auto-selection on `/chat` (without explicit `?session=`) must NOT
    // clear unread/attention state until the user explicitly selects or interacts with the thread.
    await screen.findByLabelText("Active chat thread");
    expect(mock.client.markChatSessionRead).not.toHaveBeenCalled();

    // Archived unread session (chat_archived_5) must NOT inflate the badge;
    // pushing a live attention event for chat_active_3 updates badge cleanly.
    act(() => {
      mock.emitGlobalEvent({
        org_id: "org_demo",
        session_id: "chat_archived_5",
        kind: "session_snapshot",
        needs_attention: true,
        last_read_seq: 0,
        latest_event_seq: 3,
        unread_count: 3,
        timestamp: new Date(Date.now() + 1_000).toISOString(),
      });
      mock.emitGlobalEvent({
        org_id: "org_demo",
        session_id: "chat_active_3",
        kind: "turn_failed",
        needs_attention: true,
        last_read_seq: 0,
        latest_event_seq: 1,
        unread_count: 1,
        timestamp: new Date(Date.now() + 2_000).toISOString(),
      });
    });

    expect(
      await within(chatNavLink).findByLabelText(/chats? needs? attention/i),
    ).toBeInTheDocument();

    const hubSidebar = screen.getByLabelText("Chat threads hub");

    // Compact sidebar: no bulky "Chat Hub" title header, filters collapsed by default,
    // minimal 2-line rows show agent name, status, and compact elapsed time — NOT message previews or harness/product labels.
    expect(within(hubSidebar).queryByText("Chat Hub")).not.toBeInTheDocument();
    expect(
      within(hubSidebar).queryByRole("dialog", { name: "Thread filters" }),
    ).not.toBeInTheDocument();
    expect(
      within(hubSidebar).queryByText("Ready to patch auth handler."),
    ).not.toBeInTheDocument();
    expect(
      within(hubSidebar).queryByText("Design review summary."),
    ).not.toBeInTheDocument();
    expect(
      within(hubSidebar).queryByText("Dispatch Core"),
    ).not.toBeInTheDocument();
    expect(
      within(hubSidebar).queryByText(/^Codex$/),
    ).not.toBeInTheDocument();
    expect(
      within(hubSidebar).queryByText(/^Antigravity$/),
    ).not.toBeInTheDocument();
    expect(
      within(hubSidebar).getAllByText("Codex Builder").length,
    ).toBeGreaterThan(0);
    expect(
      within(hubSidebar).getAllByText(/^Needs (input|attention)$/).length,
    ).toBeGreaterThanOrEqual(2);
    // Settled idle threads stay clean without a noisy "Done" badge.
    expect(within(hubSidebar).queryByText("Done")).not.toBeInTheDocument();
    expect(within(hubSidebar).getAllByText("now").length).toBeGreaterThan(0);

    // No separate "Needs Attention" section group in default All view; attention threads stay in Pinned/Active with warm-amber highlight.
    expect(
      within(hubSidebar).queryByRole("heading", { name: /Needs Attention/i }),
    ).not.toBeInTheDocument();
    expect(
      within(hubSidebar).getByRole("heading", { name: /Pinned/i }),
    ).toBeInTheDocument();
    expect(
      within(hubSidebar).getByRole("heading", { name: /Active/i }),
    ).toBeInTheDocument();
    const liveRowEl = within(hubSidebar)
      .getByText("Live Build & Review")
      .closest(".chat-hub-row")!;
    expect(liveRowEl.classList.contains("is-attention")).toBe(true);
    const cliRowEl = within(hubSidebar)
      .getByText("CLI Docs Polish")
      .closest(".chat-hub-row")!;
    expect(cliRowEl.classList.contains("is-attention")).toBe(true);

    // Snoozed threads live in a minimized collapsible footer at the bottom in `All` view (collapsed by default).
    const snoozedFooter = within(hubSidebar).getByLabelText("Snoozed threads");
    const snoozedToggle = within(snoozedFooter).getByRole("button", {
      name: /^Snoozed\b/i,
    });
    expect(snoozedToggle).toHaveAttribute("aria-expanded", "false");
    expect(
      within(hubSidebar).queryByText("Follow up next week"),
    ).not.toBeInTheDocument();

    await user.click(snoozedToggle);
    expect(snoozedToggle).toHaveAttribute("aria-expanded", "true");
    const snoozedRowBtn = within(snoozedFooter)
      .getByText("Follow up next week")
      .closest("button")!;
    expect(within(snoozedRowBtn).getByText("Snoozed")).toBeInTheDocument();

    // Collapse footer again cleanly.
    await user.click(snoozedToggle);
    expect(snoozedToggle).toHaveAttribute("aria-expanded", "false");
    expect(
      within(hubSidebar).queryByText("Follow up next week"),
    ).not.toBeInTheDocument();

    // Blue spinning in-progress icon replaces elapsed time while a session turn is running.
    const archRowBtn = within(hubSidebar)
      .getByText("Architecture Notes")
      .closest("button")!;
    expect(within(archRowBtn).queryByText("Done")).not.toBeInTheDocument();
    expect(within(archRowBtn).getByText("now")).toBeInTheDocument();
    expect(
      within(archRowBtn).queryByLabelText("In progress"),
    ).not.toBeInTheDocument();

    act(() => {
      mock.emitGlobalEvent({
        org_id: "org_demo",
        session_id: "chat_pinned_2",
        kind: "turn_started",
        turn_id: "turn_live_arch",
        turn_status: "running",
        needs_attention: false,
        last_read_seq: 1,
        latest_event_seq: 1,
        unread_count: 0,
        timestamp: new Date(Date.now() + 3_000).toISOString(),
      });
      // Queue a second turn so completing the first turn keeps the spinner active.
      mock.emitGlobalEvent({
        org_id: "org_demo",
        session_id: "chat_pinned_2",
        kind: "turn_queued",
        turn_id: "turn_live_arch_2",
        turn_status: "queued",
        needs_attention: false,
        last_read_seq: 1,
        latest_event_seq: 2,
        unread_count: 0,
        timestamp: new Date(Date.now() + 3_500).toISOString(),
      });
    });

    expect(
      await within(archRowBtn).findByLabelText("In progress"),
    ).toBeInTheDocument();
    expect(within(archRowBtn).queryByText("Done")).not.toBeInTheDocument();
    expect(within(archRowBtn).queryByText("now")).not.toBeInTheDocument();

    // Completing turn 1 while turn 2 is still queued keeps the spinner spinning.
    act(() => {
      mock.emitGlobalEvent({
        org_id: "org_demo",
        session_id: "chat_pinned_2",
        kind: "turn_completed",
        turn_id: "turn_live_arch",
        turn_status: "completed",
        needs_attention: false,
        last_read_seq: 3,
        latest_event_seq: 3,
        unread_count: 0,
        timestamp: new Date(Date.now() + 4_000).toISOString(),
      });
    });
    expect(within(archRowBtn).getByLabelText("In progress")).toBeInTheDocument();

    // Completing turn 2 clears the spinner and restores elapsed time (no "Done" badge).
    act(() => {
      mock.emitGlobalEvent({
        org_id: "org_demo",
        session_id: "chat_pinned_2",
        kind: "turn_completed",
        turn_id: "turn_live_arch_2",
        turn_status: "completed",
        needs_attention: false,
        last_read_seq: 4,
        latest_event_seq: 4,
        unread_count: 0,
        timestamp: new Date(Date.now() + 4_500).toISOString(),
      });
    });

    await waitFor(() => {
      expect(
        within(archRowBtn).queryByLabelText("In progress"),
      ).not.toBeInTheDocument();
    });
    expect(within(archRowBtn).queryByText("Done")).not.toBeInTheDocument();
    expect(within(archRowBtn).getByText("now")).toBeInTheDocument();

    // Open compact Filter popover next to search input.
    const filterToggle = within(hubSidebar).getByRole("button", {
      name: "Filter threads",
    });
    await user.click(filterToggle);
    let filterPopover = within(hubSidebar).getByRole("dialog", {
      name: "Thread filters",
    });

    // Verify Needs Attention, Pinned (includes pinned+attention thread!), Snoozed, Archived tabs inside popover.
    await user.click(
      within(filterPopover).getByRole("tab", { name: /Needs Attention/i }),
    );
    expect(history.location.search).toContain("bucket=attention");
    expect(
      within(filterToggle).getByLabelText("1 active filter"),
    ).toBeInTheDocument();
    expect(
      await within(hubSidebar).findByText("CLI Docs Polish"),
    ).toBeInTheDocument();

    await user.click(
      within(filterPopover).getByRole("tab", { name: /Pinned/i }),
    );
    expect(history.location.search).toContain("bucket=pinned");
    // Switching buckets or filters after passive initial auto-selection must NOT promote
    // `?session=` into the URL or trigger markChatSessionRead!
    expect(history.location.search).not.toContain("session=");
    expect(mock.client.markChatSessionRead).not.toHaveBeenCalled();
    expect(
      within(hubSidebar).getByText("Architecture Notes"),
    ).toBeInTheDocument();
    expect(
      within(hubSidebar).getByText("Live Build & Review"),
    ).toBeInTheDocument();

    await user.click(
      within(filterPopover).getByRole("tab", { name: /Snoozed/i }),
    );
    expect(
      await within(hubSidebar).findByText("Follow up next week"),
    ).toBeInTheDocument();
    // Redundant bottom Snoozed footer is hidden when explicitly filtered to Snoozed bucket.
    expect(
      within(hubSidebar).queryByLabelText("Snoozed threads"),
    ).not.toBeInTheDocument();

    // Archived is NOT hidden inside the filter popover; it lives in a dedicated collapsible
    // footer at the bottom of the thread list.
    expect(
      within(filterPopover).queryByRole("tab", { name: /Archived/i }),
    ).not.toBeInTheDocument();

    await user.click(within(filterPopover).getByRole("tab", { name: /All/i }));

    const archivedFooter = within(hubSidebar).getByLabelText(
      "Archived threads",
    );
    await user.click(
      within(archivedFooter).getByRole("button", { name: /^Archived\b/i }),
    );
    expect(
      await within(archivedFooter).findByText("Old Sprint Retro"),
    ).toBeInTheDocument();
    // Collapse back so focus & search assertions stay scoped cleanly.
    await user.click(
      within(archivedFooter).getByRole("button", { name: /^Archived\b/i }),
    );

    // Inline Focus button on Archived footer focuses exclusively on Archived threads
    // and exposes a Show all button to return to All view.
    await user.click(
      within(archivedFooter).getByRole("button", {
        name: "Focus Archived threads",
      }),
    );
    expect(history.location.search).toContain("bucket=archived");
    expect(
      within(hubSidebar).queryByLabelText("Archived threads"),
    ).not.toBeInTheDocument();
    expect(
      await within(hubSidebar).findByText("Old Sprint Retro"),
    ).toBeInTheDocument();
    // Even when a focused bucket becomes empty, the Show all button stays available.
    const searchInput = within(hubSidebar).getByLabelText("Search threads");
    await user.type(searchInput, "NoSuchThreadXYZ");
    expect(
      within(hubSidebar).getByText("No threads match this filter."),
    ).toBeInTheDocument();
    expect(
      within(hubSidebar).getByRole("button", { name: "Show all threads" }),
    ).toBeInTheDocument();
    await user.clear(searchInput);
    await user.click(
      within(hubSidebar).getByRole("button", { name: "Show all threads" }),
    );
    expect(
      within(hubSidebar).getByLabelText("Archived threads"),
    ).toBeInTheDocument();

    // Inline Focus button on Active section preserves unpinned attention/unread threads.
    await user.click(
      within(hubSidebar).getByRole("button", { name: "Focus Active threads" }),
    );
    expect(history.location.search).toContain("bucket=active");
    expect(
      within(hubSidebar).getByText("CLI Docs Polish"),
    ).toBeInTheDocument();
    await user.click(
      within(hubSidebar).getByRole("button", { name: "Show all threads" }),
    );

    // Inline Focus button on Pinned section focuses strictly on Pinned threads.
    await user.click(
      within(hubSidebar).getByRole("button", { name: "Focus Pinned threads" }),
    );
    expect(history.location.search).toContain("bucket=pinned");
    await user.click(
      within(hubSidebar).getByRole("button", { name: "Show all threads" }),
    );

    // Search input filtering on compact toolbar row highlights active matches
    // and auto-expands the capped Archived footer when archived threads match.
    await user.type(searchInput, "Architecture");
    const archTitle = within(hubSidebar).getByTitle("Architecture Notes");
    expect(archTitle).toBeInTheDocument();
    expect(archTitle.querySelector("mark.chat-hub-search-mark")).toHaveTextContent(
      "Architecture",
    );
    expect(archTitle.closest(".chat-hub-row")).toHaveClass("is-search-match");
    expect(
      within(hubSidebar).queryByText("Live Build & Review"),
    ).not.toBeInTheDocument();

    await user.clear(searchInput);
    await user.type(searchInput, "Old Sprint");
    const matchedArchivedFooter = within(hubSidebar).getByLabelText(
      "Archived threads",
    );
    expect(matchedArchivedFooter).toHaveClass("chat-hub-archived-footer");
    const archivedTitle =
      within(matchedArchivedFooter).getByTitle("Old Sprint Retro");
    expect(archivedTitle).toBeInTheDocument();
    expect(archivedTitle.closest(".chat-hub-row")).toHaveClass(
      "is-archived",
      "is-search-match",
    );
    await user.clear(searchInput);

    // Re-open filter popover (clicking the Archived footer outside dismissed it)
    // before testing entity filters inside the popover.
    await user.click(filterToggle);
    filterPopover = within(hubSidebar).getByRole("dialog", {
      name: "Thread filters",
    });

    // Filter by Agent -> Product -> Project -> Ticket -> Clear filters inside popover.
    await user.selectOptions(
      within(filterPopover).getByLabelText("Filter by Agent"),
      "agent_agy",
    );
    expect(history.location.search).toContain("agentId=agent_agy");
    expect(
      within(hubSidebar).queryByText("Live Build & Review"),
    ).not.toBeInTheDocument();
    await user.click(
      within(filterPopover).getByRole("button", { name: "Clear filters" }),
    );

    await user.selectOptions(
      within(filterPopover).getByLabelText("Filter by Product"),
      "prod_core",
    );
    await user.selectOptions(
      within(filterPopover).getByLabelText("Filter by Project"),
      "proj_1",
    );
    await user.selectOptions(
      within(filterPopover).getByLabelText("Filter by Ticket"),
      "tkt_1",
    );
    expect(history.location.search).toContain("ticketId=tkt_1");
    expect(
      within(filterToggle).getByLabelText("3 active filters"),
    ).toBeInTheDocument();
    expect(
      within(hubSidebar).getByText("Live Build & Review"),
    ).toBeInTheDocument();

    // Escape closes the Filter popover cleanly and restores focus to the filter toggle button.
    await user.keyboard("{Escape}");
    expect(
      within(hubSidebar).queryByRole("dialog", { name: "Thread filters" }),
    ).not.toBeInTheDocument();
    expect(filterToggle).toHaveFocus();

    rendered.unmount();
    expect(mock.globalStreams[0]?.close).toHaveBeenCalledTimes(1);
  });

  it("supports all thread actions (Pin, Rename, Mark Unread/Read, Preset + Custom Snooze, Clear Snooze, Archive/Restore) and + New Chat validation & worktree options", async () => {
    const user = userEvent.setup();
    const mock = createChatHubMockClient();
    const history = createMemoryHistory({
      initialEntries: ["/chat?session=chat_pinned_2"],
    });

    render(<App apiClient={mock.client} history={history} />);
    const hubSidebar = await screen.findByLabelText("Chat threads hub");
    await within(hubSidebar).findByText("CLI Docs Polish");

    // 1. Pin + Mark Unread on CLI Docs Polish via portaled row menu (mounted directly in document.body).
    await user.click(
      within(hubSidebar).getByRole("button", {
        name: "Thread actions for CLI Docs Polish",
      }),
    );
    const firstMenu = screen.getByRole("menu", {
      name: "Actions for CLI Docs Polish",
    });
    expect(firstMenu.parentElement).toBe(document.body);
    await user.click(within(firstMenu).getByRole("menuitem", { name: "Pin" }));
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
    await user.click(screen.getByRole("menuitem", { name: "Mark Unread" }));
    await waitFor(() => {
      expect(mock.client.updateChatSession).toHaveBeenCalledWith(
        "chat_active_3",
        expect.objectContaining({ needs_attention: true }),
      );
    });

    // 2. Inline Rename on CLI Docs Polish.
    await user.click(
      within(hubSidebar).getByRole("button", {
        name: "Thread actions for CLI Docs Polish",
      }),
    );
    await user.click(screen.getByRole("menuitem", { name: "Rename" }));
    const renameInput = within(hubSidebar).getByLabelText(
      "Rename thread CLI Docs Polish",
    );
    await user.clear(renameInput);
    await user.type(renameInput, "CLI Reference Guide");
    await user.click(within(hubSidebar).getByRole("button", { name: "Save" }));
    await waitFor(() => {
      expect(mock.client.updateChatSession).toHaveBeenCalledWith(
        "chat_active_3",
        expect.objectContaining({ title: "CLI Reference Guide" }),
      );
    });

    // 3. Custom Snooze validation (rejects past timestamp, accepts future timestamp) + Clear Snooze.
    await user.click(
      within(hubSidebar).getByRole("button", {
        name: "Thread actions for CLI Reference Guide",
      }),
    );
    const snoozeMenu = screen.getByRole("menu", {
      name: "Actions for CLI Reference Guide",
    });
    const customInput = within(snoozeMenu).getByLabelText("Custom snooze");
    const pastValue = formatLocalDatetimeInputValue(
      new Date(Date.now() - 3_600_000),
    );
    fireEvent.change(customInput, { target: { value: pastValue } });
    await user.click(
      within(snoozeMenu).getByRole("button", { name: "Set Snooze" }),
    );
    expect(
      await within(snoozeMenu).findByText(/must be in the future/i),
    ).toBeInTheDocument();

    const futureDate = new Date(Date.now() + 2 * 86_400_000);
    const futureValue = formatLocalDatetimeInputValue(futureDate);
    fireEvent.change(customInput, { target: { value: futureValue } });
    await user.click(
      within(snoozeMenu).getByRole("button", { name: "Set Snooze" }),
    );
    await waitFor(() => {
      expect(mock.client.updateChatSession).toHaveBeenCalledWith(
        "chat_active_3",
        expect.objectContaining({ snoozed_until: expect.any(String) }),
      );
    });

    // Clear Snooze on Follow up next week (via Filter popover -> Snoozed tab)
    await user.click(
      within(hubSidebar).getByRole("button", { name: "Filter threads" }),
    );
    const filterDialog = within(hubSidebar).getByRole("dialog", {
      name: "Thread filters",
    });
    await user.click(
      within(filterDialog).getByRole("tab", { name: /Snoozed/i }),
    );
    await user.keyboard("{Escape}");
    await user.click(
      within(hubSidebar).getByRole("button", {
        name: "Thread actions for Follow up next week",
      }),
    );
    await user.click(screen.getByRole("menuitem", { name: "Clear Snooze" }));
    await waitFor(() => {
      expect(mock.client.updateChatSession).toHaveBeenCalledWith(
        "chat_snoozed_4",
        expect.objectContaining({ clear_snoozed_until: true }),
      );
    });

    // Expand Archived footer down below & Unarchive
    const archivedFooter2 = within(hubSidebar).getByLabelText(
      "Archived threads",
    );
    await user.click(
      within(archivedFooter2).getByRole("button", { name: /^Archived\b/i }),
    );
    await user.click(
      within(archivedFooter2).getByRole("button", {
        name: "Thread actions for Old Sprint Retro",
      }),
    );
    await user.click(screen.getByRole("menuitem", { name: "Unarchive" }));
    await waitFor(() => {
      expect(mock.client.updateChatSession).toHaveBeenCalledWith(
        "chat_archived_5",
        expect.objectContaining({ status: "active" }),
      );
    });

    // 4. Compact `+` New Chat button opens modal with validation + Project-scoped worktree + monotonic autonomy step-down.
    await user.click(
      within(hubSidebar).getByRole("button", { name: "New Chat" }),
    );
    const modal = await screen.findByRole("dialog", {
      name: "New Agent Chat Thread",
    });

    // Under default Workspace scope, isolated worktree binding is disabled with explanatory note.
    const worktreeCheckbox = within(modal).getByLabelText(
      /Attach isolated Git worktree/i,
    );
    expect(worktreeCheckbox).toBeDisabled();
    expect(
      within(modal).getByText(
        /Select a Product, Project, or Ticket scope to attach an isolated Git worktree/i,
      ),
    ).toBeInTheDocument();

    await user.selectOptions(within(modal).getByLabelText("Scope"), "project");
    expect(worktreeCheckbox).not.toBeDisabled();
    // Submitting without picking a project shows validation error.
    await user.click(within(modal).getByRole("button", { name: "Start Chat" }));
    expect(
      await within(modal).findByText(/Select a Project/i),
    ).toBeInTheDocument();

    await user.selectOptions(within(modal).getByLabelText("Project"), "proj_1");
    await user.type(
      within(modal).getByLabelText("Title (optional)"),
      "Worktree Feature Chat",
    );
    await user.click(
      within(modal).getByLabelText(/Attach isolated Git worktree/i),
    );
    // Submitting with worktree checked but empty repo shows validation error.
    await user.click(within(modal).getByRole("button", { name: "Start Chat" }));
    expect(
      await within(modal).findByText(/Enter a repository/i),
    ).toBeInTheDocument();

    // Scope-aware datalist populated from Project's parent Product (`acme/dispatch`).
    expect(
      modal.querySelector('datalist#hub-repo-suggestions option[value="acme/dispatch"]'),
    ).not.toBeNull();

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
          scope_kind: "project",
          product_id: "prod_core",
          project_id: "proj_1",
          title: "Worktree Feature Chat",
          repository: "acme/dispatch",
          base_ref: "release/v1",
          autonomy_override: "plan_read_only",
        }),
      );
    });

    // Newly created chat automatically focuses the composer textarea so the user
    // can begin typing immediately.
    const composer = await screen.findByLabelText("Message Codex Builder");
    await waitFor(() => {
      expect(composer).toHaveFocus();
    });
  });

  it("streams DeltaText without mark-read storms, preserves finalText across turn_completed finalization race, resolves approvals, supports Steer/Queue/Stop, and loads checkpoint diff + rollback", async () => {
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

    // Auto-marked session read once on initial idle view.
    await waitFor(() => {
      expect(mock.client.markChatSessionRead).toHaveBeenCalledTimes(1);
    });
    expect(mock.client.markChatSessionRead).toHaveBeenCalledWith(
      "chat_attn_1",
      { read_seq: 2 },
      { orgId: undefined },
    );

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

    // Verify the live session SSE stream was NOT torn down/reconnected after rollback!
    expect(mock.client.openChatSessionStream).toHaveBeenCalledTimes(1);

    // Send a new live turn -> stream DeltaText + ToolCall + Approvals.
    const composer = within(mainPane).getByLabelText("Message Codex Builder");
    await user.type(composer, "Run test suite{Enter}");
    await waitFor(() => {
      expect(mock.client.createChatTurn).toHaveBeenCalledWith(
        "chat_attn_1",
        { content: "Run test suite", mode: "send" },
        { orgId: undefined },
      );
    });

    // Currently open thread row immediately shows blue spinning "In progress" icon while running.
    const hubSidebar = screen.getByLabelText("Chat threads hub");
    const liveRowBtn = within(hubSidebar)
      .getByText("Live Build & Review")
      .closest("button")!;
    expect(
      await within(liveRowBtn).findByLabelText("In progress"),
    ).toBeInTheDocument();

    const runningTurnId = "turn_chat_attn_1_2";
    const markReadCountBeforeStream =
      vi.mocked(mock.client.markChatSessionRead).mock.calls.length;

    act(() => {
      mock.emitSessionEvent("chat_attn_1", {
        org_id: "org_demo",
        session_id: "chat_attn_1",
        seq: 3,
        turn_id: runningTurnId,
        event_type: "delta_text",
        payload: { event_type: "delta_text", delta: "Running " },
        created_at: mock.nowIso,
      });
      mock.emitSessionEvent("chat_attn_1", {
        org_id: "org_demo",
        session_id: "chat_attn_1",
        seq: 4,
        turn_id: runningTurnId,
        event_type: "delta_text",
        payload: { event_type: "delta_text", delta: "unit tests..." },
        created_at: mock.nowIso,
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
        created_at: mock.nowIso,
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
        created_at: mock.nowIso,
      });
    });

    expect(
      await within(transcript).findByText("Running unit tests..."),
    ).toBeInTheDocument();
    // Streaming tokens must be coalesced (debounced), NOT firing markChatSessionRead per token!
    expect(mock.client.markChatSessionRead).toHaveBeenCalledTimes(
      markReadCountBeforeStream,
    );

    const workSummaryBtn = within(transcript).getByRole("button", {
      name: /Working · 1 tool call/i,
    });
    expect(workSummaryBtn).toHaveAttribute("aria-expanded", "false");
    await user.click(workSummaryBtn);
    expect(workSummaryBtn).toHaveAttribute("aria-expanded", "true");
    const toolCard = within(transcript).getByTestId("tool-card-call_test_1");
    await user.click(within(toolCard).getByRole("button", { name: "Details" }));
    expect(within(toolCard).getByText("42 passed, 0 failed")).toBeInTheDocument();

    // Steer (Codex supports_steer: true) + Queue follow-up.
    await user.type(composer, "Focus on auth tests only");
    await user.click(within(mainPane).getByRole("button", { name: "Steer" }));
    await waitFor(() => {
      expect(mock.client.steerChatTurn).toHaveBeenCalledWith(
        "chat_attn_1",
        runningTurnId,
        { content: "Focus on auth tests only" },
        { orgId: undefined },
      );
    });

    await user.type(composer, "Then summarize results");
    await user.click(
      within(mainPane).getByRole("button", { name: "Queue" }),
    );
    await waitFor(() => {
      expect(mock.client.createChatTurn).toHaveBeenCalledWith(
        "chat_attn_1",
        { content: "Then summarize results", mode: "send" },
        { orgId: undefined },
      );
    });

    // Inline Approve & Reject approval cards (without tearing down SSE stream!).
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
        created_at: mock.nowIso,
      });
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
        created_at: mock.nowIso,
      });
    });

    const approveCard = await within(transcript).findByRole("region", {
      name: /Approval request: push code/i,
    });
    await user.click(within(approveCard).getByRole("button", { name: "Approve" }));
    await waitFor(() => {
      expect(mock.client.resolveChatApproval).toHaveBeenCalledWith(
        "chat_attn_1",
        "card_live_99",
        { approve: true, note: undefined, org_id: undefined },
        { orgId: undefined },
      );
    });

    const rejectCard = await within(transcript).findByRole("region", {
      name: /Approval request: deploy production/i,
    });
    await user.type(
      within(rejectCard).getByLabelText(/Approval note/i),
      "Hold until staging check passes",
    );
    await user.click(within(rejectCard).getByRole("button", { name: "Reject" }));
    await waitFor(() => {
      expect(mock.client.resolveChatApproval).toHaveBeenCalledWith(
        "chat_attn_1",
        "card_live_100",
        {
          approve: false,
          note: "Hold until staging check passes",
          org_id: undefined,
        },
        { orgId: undefined },
      );
    });

    // SSE stream stayed continuously open without reconnect churn during approvals.
    expect(mock.client.openChatSessionStream).toHaveBeenCalledTimes(1);

    // Emit cardless blocked approval_resolved where summary === reason:
    // must render message ONCE (never duplicate `Reason: ...`).
    act(() => {
      mock.emitSessionEvent("chat_attn_1", {
        org_id: "org_demo",
        session_id: "chat_attn_1",
        seq: 9,
        turn_id: runningTurnId,
        event_type: "approval_resolved",
        payload: {
          event_type: "approval_resolved",
          approved: false,
          resolution: "policy_blocked",
          reason:
            "approval request blocked: missing required product or policy target context",
        },
        created_at: mock.nowIso,
      });
    });
    const blockedCard = await within(transcript).findByRole("region", {
      name: /Approval request: policy blocked/i,
    });
    expect(
      within(blockedCard).getByText(
        "approval request blocked: missing required product or policy target context",
      ),
    ).toBeInTheDocument();
    expect(
      within(blockedCard).queryByText(/^Reason:/),
    ).not.toBeInTheDocument();

    // Emit turn_completed BEFORE persisted agent_message_id exists in getChatSession:
    // reconciled fallback bubble must render final_text immediately without vanishing!
    act(() => {
      mock.emitSessionEvent("chat_attn_1", {
        org_id: "org_demo",
        session_id: "chat_attn_1",
        seq: 10,
        turn_id: runningTurnId,
        event_type: "turn_completed",
        payload: {
          event_type: "turn_completed",
          final_text: "All 42 unit tests passed cleanly.",
        },
        created_at: mock.nowIso,
      });
    });
    expect(
      await within(transcript).findByText("All 42 unit tests passed cleanly."),
    ).toBeInTheDocument();

    // Sticky-bottom scroll: scrolling up shows floating "Jump to bottom" button; clicking snaps back to bottom.
    Object.defineProperty(transcript, "scrollHeight", {
      configurable: true,
      value: 1200,
    });
    Object.defineProperty(transcript, "clientHeight", {
      configurable: true,
      value: 400,
    });
    transcript.scrollTop = 100;
    fireEvent.scroll(transcript);
    const jumpBtn = await within(mainPane).findByRole("button", {
      name: /Jump to bottom/i,
    });
    await user.click(jumpBtn);
    expect(transcript.scrollTop).toBe(1200);
    expect(
      within(mainPane).queryByRole("button", { name: /Jump to bottom/i }),
    ).not.toBeInTheDocument();

    // Verify conservative initial loading params (limit: 30, excludeDeltas: true).
    expect(mock.client.getChatSession).toHaveBeenCalledWith(
      "chat_attn_1",
      expect.objectContaining({ limit: 30 }),
    );
    expect(mock.client.listChatTurns).toHaveBeenCalledWith(
      "chat_attn_1",
      expect.objectContaining({ limit: 30 }),
    );
    expect(mock.client.listChatEvents).toHaveBeenCalledWith(
      "chat_attn_1",
      expect.objectContaining({ excludeDeltas: true }),
      expect.anything(),
    );

    // Scrolling the right-pane transcript must NOT close an open sidebar portaled row menu!
    await user.click(
      within(hubSidebar).getByRole("button", {
        name: "Thread actions for Architecture Notes",
      }),
    );
    expect(
      screen.getByRole("menu", { name: "Actions for Architecture Notes" }),
    ).toBeInTheDocument();
    fireEvent.scroll(transcript);
    expect(
      screen.getByRole("menu", { name: "Actions for Architecture Notes" }),
    ).toBeInTheDocument();
    await user.keyboard("{Escape}");

    // Stop / Interrupt queued follow-up turn -> active spinner clears once no running/queued turns remain.
    await user.click(within(mainPane).getByRole("button", { name: "Stop" }));
    await waitFor(() => {
      expect(mock.client.interruptChatTurn).toHaveBeenCalled();
    });
    await waitFor(() => {
      expect(
        within(liveRowBtn).queryByLabelText("In progress"),
      ).not.toBeInTheDocument();
    });

    // Stream error state surfaces Disconnected pill + manual Reconnect button.
    act(() => {
      mock.activeSessionStreams.get("chat_attn_1")?.opts.onStateChange?.("error");
    });
    expect(
      await within(mainPane).findByText("Disconnected"),
    ).toBeInTheDocument();
    const reconnectBtn = within(mainPane).getByRole("button", {
      name: "Reconnect",
    });
    const streamCallsBeforeReconnect =
      vi.mocked(mock.client.openChatSessionStream).mock.calls.length;
    await user.click(reconnectBtn);
    await waitFor(() => {
      expect(mock.client.openChatSessionStream).toHaveBeenCalledTimes(
        streamCallsBeforeReconnect + 1,
      );
    });

    // Switching to Antigravity session closes prior stream, hides Steer, and shows provider setup callout.
    const firstStreamClose = mock.activeSessionStreams.get("chat_attn_1")!.close;
    await user.click(within(hubSidebar).getByText("Architecture Notes"));
    await waitFor(() => {
      expect(firstStreamClose).toHaveBeenCalled();
    });
    expect(
      await within(mainPane).findByText(/Open Agent Settings/i),
    ).toBeInTheDocument();
    expect(
      within(mainPane).queryByRole("button", { name: "Steer" }),
    ).not.toBeInTheDocument();

    const secondStreamClose =
      mock.activeSessionStreams.get("chat_pinned_2")!.close;
    rendered.unmount();
    expect(secondStreamClose).toHaveBeenCalled();
  });

  it("keeps turn status and Stop inside the composer, and offers Steer and Queue only once there is text", async () => {
    const user = userEvent.setup();
    const mock = createChatHubMockClient();
    const { container } = render(
      <App
        apiClient={mock.client}
        history={createMemoryHistory({
          initialEntries: ["/chat?session=chat_attn_1"],
        })}
      />,
    );
    const mainPane = await screen.findByLabelText("Active chat thread");
    const composer = await within(mainPane).findByLabelText(
      "Message Codex Builder",
    );
    const footer = container.querySelector<HTMLElement>(
      ".agent-chat-composer-footer",
    )!;
    const button = (name: string) =>
      within(footer).queryByRole("button", { name });

    // Idle: Send as usual, no turn status.
    expect(button("Send")).toBeDisabled();
    expect(button("Stop")).toBeNull();
    expect(within(footer).queryByRole("status")).toBeNull();

    await waitFor(() => expect(composer).toBeEnabled());
    await user.type(composer, "Run test suite{Enter}");

    // Running with an empty composer: only Stop on the right.
    const stop = await within(footer).findByRole("button", { name: "Stop" });
    expect(container.querySelector(".chat-turn-controls-bar")).toBeNull();
    const status = within(footer).getByRole("status");
    expect(status).toHaveTextContent("Running");
    expect(status.previousElementSibling).toBe(button("Compact"));
    for (const name of ["Send", "Queue", "Steer"]) {
      expect(button(name)).toBeNull();
    }

    // Whitespace is nothing to send; text reveals both, left of Stop.
    await user.type(composer, "  ");
    expect(button("Queue")).toBeNull();
    await user.type(composer, "Then summarize");
    const actions = stop.parentElement!;
    expect(
      within(actions)
        .getAllByRole("button")
        .map((el) => el.textContent),
    ).toEqual(["Steer", "Queue", "Stop"]);
    expect(button("Queue")).toHaveAttribute("type", "submit");
    expect(stop).toHaveAttribute("type", "button");

    // Enter queues the follow-up and returns to Stop alone.
    await user.type(composer, "{Enter}");
    await waitFor(() => {
      expect(mock.client.createChatTurn).toHaveBeenLastCalledWith(
        "chat_attn_1",
        { content: "Then summarize", mode: "send" },
        { orgId: undefined },
      );
    });
    expect(await within(footer).findByText("1 queued")).toBeInTheDocument();
    expect(button("Queue")).toBeNull();
    expect(mock.client.interruptChatTurn).not.toHaveBeenCalled();

    await user.click(stop);
    await waitFor(() => {
      expect(mock.client.interruptChatTurn).toHaveBeenCalledWith(
        "chat_attn_1",
        "turn_chat_attn_1_2",
        { reason: "Interrupted by operator" },
        { orgId: undefined },
      );
    });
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

  it("runs the session actions from the dock beside the composer", async () => {
    const user = userEvent.setup();
    const mock = createChatHubMockClient();
    const { container } = render(
      <App
        apiClient={mock.client}
        history={createMemoryHistory({
          initialEntries: ["/chat?session=chat_attn_1"],
        })}
      />,
    );
    const dock = await screen.findByRole("group", { name: "Chat actions" });
    const header = container.querySelector<HTMLElement>(
      ".agent-chat-session-bar",
    )!;
    expect(dock.closest(".agent-chat-dock")).not.toBeNull();
    expect(within(header).queryAllByRole("button")).toHaveLength(0);
    const expectUpdate = (body: object) =>
      waitFor(() => {
        expect(mock.client.updateChatSession).toHaveBeenLastCalledWith(
          "chat_attn_1",
          expect.objectContaining(body),
          expect.anything(),
        );
      });

    // Rename edits in the header; pressing it again keeps the edit and refocuses it.
    const rename = within(dock).getByRole("button", { name: "Rename" });
    expect(rename).toHaveAttribute("title", "Rename");
    await user.click(rename);
    const input = within(header).getByLabelText("Rename chat session");
    expect(input).toHaveFocus();
    await user.clear(input);
    await user.type(input, "Auth review");
    await user.click(rename);
    expect(input).toHaveFocus();
    expect(input).toHaveValue("Auth review");
    await user.keyboard("{Enter}");
    await expectUpdate({ title: "Auth review" });
    expect(
      await within(header).findByRole("heading", { name: "Auth review" }),
    ).toBeInTheDocument();

    await user.click(within(dock).getByRole("button", { name: "Unpin" }));
    await expectUpdate({ pinned: false });

    await user.click(
      await within(dock).findByRole("button", { name: "Snooze" }),
    );
    await user.click(
      within(within(dock).getByRole("menu", { name: "Snooze thread" })).getByRole(
        "menuitem",
        { name: "1 hour" },
      ),
    );
    await expectUpdate({ snoozed_until: expect.any(String) });
    expect(
      await within(dock).findByRole("button", { name: "Snoozed" }),
    ).toBeInTheDocument();

    await user.click(within(dock).getByRole("button", { name: "Archive" }));
    await expectUpdate({ status: "archived" });
    await user.click(
      await within(dock).findByRole("button", { name: "Restore" }),
    );
    await expectUpdate({ status: "active" });
  });

  it("loads latest 30 messages first, paginates older history via Load earlier messages without scroll jump, and hydrates running spinner from session_snapshot", async () => {
    const user = userEvent.setup();
    const mock = createChatHubMockClient();

    // Override chat_pinned_2 with 35 messages so page 1 returns seq 6..35 (has_more: true)
    // and clicking "Load earlier messages" fetches seq 1..5 via beforeSeq: 6!
    const manyMessages: AgentChatMessageItem[] = Array.from(
      { length: 35 },
      (_, i) => ({
        id: `msg_many_${i + 1}`,
        session_id: "chat_pinned_2",
        seq: i + 1,
        role: i % 2 === 0 ? ("owner" as const) : ("agent" as const),
        content: `Paginated message #${i + 1}`,
        status: "completed" as const,
        created_at: mock.nowIso,
      }),
    );
    mock.client.getChatSession = vi.fn(async (sessionId, orgIdOrOptions) => {
      const opts =
        typeof orgIdOrOptions === "object" && orgIdOrOptions !== null
          ? orgIdOrOptions
          : {};
      const list = sessionId === "chat_pinned_2" ? manyMessages : [];
      const filtered =
        opts.beforeSeq !== undefined
          ? list.filter((m) => m.seq < opts.beforeSeq!)
          : list;
      const limit = opts.limit ?? 30;
      const page = filtered.slice(-limit);
      const listRes = await mock.client.listChatSessions();
      const session = listRes.sessions.find((s) => s.id === sessionId)!;
      return {
        session,
        messages: page,
        has_more: filtered.length > page.length,
        oldest_seq: page[0]?.seq,
      };
    });

    const history = createMemoryHistory({
      initialEntries: ["/chat?session=chat_pinned_2"],
    });
    render(<App apiClient={mock.client} history={history} />);

    const mainPane = await screen.findByLabelText("Active chat thread");
    const transcript = await within(mainPane).findByRole("log", {
      name: "Transcript for Architecture Notes",
    });

    // Latest 30 messages loaded (seq 6..35); seq 1..5 not yet in DOM.
    expect(
      await within(transcript).findByText("Paginated message #35"),
    ).toBeInTheDocument();
    expect(
      within(transcript).getByText("Paginated message #6"),
    ).toBeInTheDocument();
    expect(
      within(transcript).queryByText("Paginated message #1"),
    ).not.toBeInTheDocument();

    // Hydrate running spinner from authoritative org `session_snapshot` event.
    const hubSidebar = screen.getByLabelText("Chat threads hub");
    const activeRowBtn = within(hubSidebar)
      .getByText("CLI Docs Polish")
      .closest("button")!;
    act(() => {
      mock.emitGlobalEvent({
        org_id: "org_demo",
        session_id: "chat_active_3",
        kind: "session_snapshot",
        turn_id: "turn_bg_active",
        turn_status: "running",
        needs_attention: false,
        last_read_seq: 0,
        latest_event_seq: 1,
        unread_count: 0,
        timestamp: new Date(Date.now() + 2_000).toISOString(),
      });
    });
    expect(
      await within(activeRowBtn).findByLabelText("In progress"),
    ).toBeInTheDocument();

    // Load earlier messages via beforeSeq: 6 and verify seq 1..5 prepend cleanly.
    const loadMoreBtn = within(transcript).getByRole("button", {
      name: "Load earlier messages",
    });
    await user.click(loadMoreBtn);
    expect(
      await within(transcript).findByText("Paginated message #1"),
    ).toBeInTheDocument();
    expect(
      within(transcript).getByText("Paginated message #35"),
    ).toBeInTheDocument();
    expect(mock.client.getChatSession).toHaveBeenCalledWith(
      "chat_pinned_2",
      expect.objectContaining({ limit: 30, beforeSeq: 6 }),
    );
    expect(
      within(transcript).queryByRole("button", {
        name: "Load earlier messages",
      }),
    ).not.toBeInTheDocument();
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

  it("keeps Needs input active on pending approvals until resolved, supports slash palette /compact & skills, context ring, sub-agents strip, and isolates out-of-window historical events", async () => {
    const user = userEvent.setup();
    const mock = createChatHubMockClient();

    // Mark chat_attn_1 as having an unresolved pending approval (pending_approval_count: 1)
    // and ensure markChatSessionRead preserves needs_attention while pending_approval_count > 0.
    let pendingCount = 1;
    let currentContextUsage: {
      used_tokens: number;
      max_tokens: number;
      percent_used: number;
      compacted_at?: string;
    } = {
      used_tokens: 150_000,
      max_tokens: 200_000,
      percent_used: 75,
    };
    const baseList = mock.client.listChatSessions;
    mock.client.listChatSessions = vi.fn(async (params) => {
      const res = await baseList(params);
      return {
        ...res,
        sessions: res.sessions.map((s) =>
          s.id === "chat_attn_1"
            ? {
                ...s,
                pending_approval_count: pendingCount,
                needs_attention: pendingCount > 0 ? true : s.needs_attention,
              }
            : s,
        ),
      };
    });
    const baseDetail = mock.client.getChatSession;
    mock.client.getChatSession = vi.fn(async (sessionId, opts) => {
      const res = await baseDetail(sessionId, opts);
      if (sessionId !== "chat_attn_1") return res;
      return {
        ...res,
        session: {
          ...res.session,
          pending_approval_count: pendingCount,
          needs_attention: pendingCount > 0 ? true : res.session.needs_attention,
        },
        context_usage: currentContextUsage,
        sub_agents: [
          {
            id: "sa_explorer",
            role: "Codebase Researcher",
            status: "running" as const,
            summary: "Inspecting chat engine",
            started_at: mock.nowIso,
          },
        ],
      };
    });
    const baseCompact = mock.client.compactChatSession;
    mock.client.compactChatSession = vi.fn(async (sessionId, opts) => {
      const res = await baseCompact(sessionId, opts);
      currentContextUsage = res.context_usage;
      return res;
    });
    mock.client.markChatSessionRead = vi.fn(async (sessionId) => {
      const listRes = await mock.client.listChatSessions();
      const existing = listRes.sessions.find((s) => s.id === sessionId)!;
      return {
        session: {
          ...existing,
          last_read_seq: existing.latest_event_seq ?? 0,
          unread_count: 0,
          needs_attention: (existing.pending_approval_count ?? 0) > 0,
        },
      };
    });
    // Include an out-of-window historical tool_call_started event whose turn is NOT loaded in turns,
    // plus an active pending approval card.
    mock.client.listChatEvents = vi.fn(async (sessionId) => {
      if (sessionId !== "chat_attn_1") {
        return { session_id: sessionId, events: [], latest_seq: 0 };
      }
      return {
        session_id: sessionId,
        events: [
          {
            org_id: "org_demo",
            session_id: "chat_attn_1",
            seq: 1,
            turn_id: "turn_unloaded_old",
            event_type: "tool_call_started",
            payload: {
              call_id: "call_old_unloaded",
              tool_name: "legacy_hidden_tool",
              summary: "Should not leak at bottom",
            },
            created_at: mock.nowIso,
          },
          {
            org_id: "org_demo",
            session_id: "chat_attn_1",
            seq: 2,
            turn_id: "turn_old_pending_approval",
            event_type: "approval_requested",
            payload: {
              decision_card_id: "card_persist_1",
              action: "run_tests",
              summary: "Run local repository tests",
            },
            created_at: mock.nowIso,
          },
        ],
        latest_seq: 2,
      };
    });

    const history = createMemoryHistory({
      initialEntries: ["/chat?session=chat_attn_1"],
    });
    render(<App apiClient={mock.client} history={history} />);

    const hubSidebar = await screen.findByLabelText("Chat threads hub");
    const mainPane = await screen.findByLabelText("Active chat thread");
    const transcript = await within(mainPane).findByRole("log", {
      name: "Transcript for Live Build & Review",
    });

    // 1. Out-of-window historical tool call does NOT leak at the bottom, while pending approval stays visible!
    expect(
      within(transcript).queryByText("legacy_hidden_tool"),
    ).not.toBeInTheDocument();
    const pendingCard = await within(transcript).findByRole("region", {
      name: /Approval request: run tests/i,
    });
    expect(pendingCard).toBeInTheDocument();

    // 2. Clicking / viewing the thread marks messages read, yet Needs input persists while approval is pending!
    const attnRowBtn = within(hubSidebar)
      .getByText("Live Build & Review")
      .closest("button")!;
    await waitFor(() => {
      expect(mock.client.markChatSessionRead).toHaveBeenCalledWith(
        "chat_attn_1",
        expect.anything(),
        expect.anything(),
      );
    });
    expect(within(attnRowBtn).getByText("Needs input")).toBeInTheDocument();

    // 3. Context window ring meter shows initial 75% (150k / 200k).
    expect(
      within(mainPane).getByLabelText(/Context window 75% · 150k \/ 200k/i),
    ).toBeInTheDocument();

    // 4. Collapsible sub-agents strip shows 1 running sub-agent, expands on click,
    //    and clicking the sub-agent row opens its inspector dialog.
    const subAgentsBtn = within(mainPane).getByRole("button", {
      name: /Sub-agents \(1\)/i,
    });
    expect(subAgentsBtn).toHaveAttribute("aria-expanded", "false");
    await user.click(subAgentsBtn);
    expect(subAgentsBtn).toHaveAttribute("aria-expanded", "true");
    const saRowBtn = within(mainPane).getByRole("button", {
      name: /Codebase Researcher/i,
    });
    expect(saRowBtn).toHaveAttribute("aria-haspopup", "dialog");
    await user.click(saRowBtn);
    const inspector = screen.getByRole("dialog", {
      name: "Codebase Researcher",
    });
    for (const text of [
      "sa_explorer",
      "Inspecting chat engine",
      "Session model",
      "gpt-5-codex",
      "Codex",
      "Awaiting output…",
    ]) {
      expect(within(inspector).getByText(text)).toBeInTheDocument();
    }
    await user.keyboard("{Escape}");
    expect(inspector).not.toBeInTheDocument();

    // 4b. Live sub_agent_updated SSE event after markChatSessionRead is NOT suppressed
    //     by session-summary latest_event_seq patches (telemetry watermark stays decoupled).
    act(() => {
      mock.emitSessionEvent("chat_attn_1", {
        org_id: "org_demo",
        session_id: "chat_attn_1",
        seq: 5,
        turn_id: "turn_old_pending_approval",
        event_type: "sub_agent_updated",
        payload: {
          sub_agent_id: "sa_live_2",
          role: "Security Auditor",
          status: "running",
          summary: "Checking CSRF headers",
        },
        created_at: mock.nowIso,
      });
    });
    expect(
      await within(mainPane).findByRole("button", {
        name: /Sub-agents \(2\)/i,
      }),
    ).toBeInTheDocument();
    expect(
      within(mainPane).getByRole("button", { name: /Security Auditor/i }),
    ).toBeInTheDocument();

    await user.click(
      within(mainPane).getByRole("button", { name: /Security Auditor/ }),
    );
    const liveInspector = screen.getByRole("dialog", {
      name: "Security Auditor",
    });
    act(() => {
      mock.emitSessionEvent("chat_attn_1", {
        org_id: "org_demo",
        session_id: "chat_attn_1",
        seq: 6,
        turn_id: "turn_old_pending_approval",
        event_type: "sub_agent_updated",
        payload: {
          sub_agent_id: "sa_live_2",
          role: "Security Auditor",
          status: "completed",
          summary: "Headers verified",
        },
        created_at: mock.nowIso,
      });
    });
    expect(
      await within(liveInspector).findByText("Headers verified"),
    ).toBeInTheDocument();
    expect(
      within(liveInspector).getByText("Checking CSRF headers"),
    ).toBeInTheDocument();
    await user.click(
      within(liveInspector).getByRole("button", { name: "Close" }),
    );

    // 5. Approving the pending card + receiving turn_completed & org SSE approval_resolved
    //    clears Needs input immediately and settles the turn to idle!
    pendingCount = 0;
    await user.click(within(pendingCard).getByRole("button", { name: "Approve" }));
    await waitFor(() => {
      expect(mock.client.resolveChatApproval).toHaveBeenCalledWith(
        "chat_attn_1",
        "card_persist_1",
        { approve: true, note: undefined, org_id: undefined },
        { orgId: undefined },
      );
    });
    act(() => {
      mock.emitSessionEvent("chat_attn_1", {
        org_id: "org_demo",
        session_id: "chat_attn_1",
        seq: 3,
        turn_id: "turn_old_pending_approval",
        event_type: "approval_resolved",
        payload: {
          decision_card_id: "card_persist_1",
          approved: true,
        },
        created_at: mock.nowIso,
      });
      mock.emitSessionEvent("chat_attn_1", {
        org_id: "org_demo",
        session_id: "chat_attn_1",
        seq: 4,
        turn_id: "turn_old_pending_approval",
        event_type: "turn_completed",
        payload: {
          final_text: "Tests passed.",
        },
        created_at: mock.nowIso,
      });
      mock.emitGlobalEvent({
        org_id: "org_demo",
        session_id: "chat_attn_1",
        kind: "approval_resolved",
        needs_attention: false,
        pending_approval_count: 0,
        last_read_seq: 6,
        latest_event_seq: 6,
        unread_count: 0,
        timestamp: new Date(Date.now() + 5_000).toISOString(),
      });
    });
    await waitFor(() => {
      expect(
        within(attnRowBtn).queryByText("Needs input"),
      ).not.toBeInTheDocument();
    });

    // 6. Slash command palette: typing `/` opens commands + skills; filtering + Enter inserts skill.
    const composer = within(mainPane).getByLabelText(
      /Message Codex Builder/i,
    );
    await user.type(composer, "/code");
    const palette = await within(mainPane).findByRole("listbox", {
      name: "Slash commands and skills",
    });
    expect(within(palette).getByText("/code-review")).toBeInTheDocument();
    await user.keyboard("{Enter}");
    expect(composer).toHaveValue("/code-review ");

    // 7. Selecting `/compact` on the now-idle session triggers compactChatSession and updates context ring to 9%.
    await user.clear(composer);
    await user.type(composer, "/comp");
    await within(mainPane).findByRole("listbox", {
      name: "Slash commands and skills",
    });
    await user.keyboard("{Enter}");
    await waitFor(() => {
      expect(mock.client.compactChatSession).toHaveBeenCalledWith(
        "chat_attn_1",
        { orgId: undefined },
      );
    });
    expect(
      await within(mainPane).findByLabelText(/Context window 9% · 18k \/ 200k/i),
    ).toBeInTheDocument();

    // 8. Clicking `/ Commands` opens & toggles off cleanly, and typing a normal message
    //    auto-closes manual palette so Enter sends the message rather than triggering a command.
    expect(mock.client.listChatSkills).toHaveBeenCalledWith(
      expect.objectContaining({ sessionId: "chat_attn_1" }),
    );
    const commandsBtn = within(mainPane).getByRole("button", {
      name: "Commands and skills",
    });
    await user.click(commandsBtn);
    const openedPalette = await within(mainPane).findByRole("listbox", {
      name: "Slash commands and skills",
    });
    expect(
      within(openedPalette).getByText("Commands & Skills (4)"),
    ).toBeInTheDocument();
    await user.click(commandsBtn);
    expect(
      within(mainPane).queryByRole("listbox", {
        name: "Slash commands and skills",
      }),
    ).not.toBeInTheDocument();

    await user.click(commandsBtn);
    await within(mainPane).findByRole("listbox", {
      name: "Slash commands and skills",
    });
    await user.type(composer, "Normal follow-up message");
    expect(
      within(mainPane).queryByRole("listbox", {
        name: "Slash commands and skills",
      }),
    ).not.toBeInTheDocument();
    await user.keyboard("{Enter}");
    await waitFor(() => {
      expect(mock.client.createChatTurn).toHaveBeenCalledWith(
        "chat_attn_1",
        { content: "Normal follow-up message", mode: "send" },
        { orgId: undefined },
      );
    });
  });

  it("hides userMessage/agentMessage tool wrappers and surfaces Command, File Edit, and Reasoning cards cleanly", async () => {
    const user = userEvent.setup();
    const mock = createChatHubMockClient();

    const history = createMemoryHistory({
      initialEntries: ["/chat?session=chat_attn_1"],
    });
    render(<App apiClient={mock.client} history={history} />);

    const mainPane = await screen.findByLabelText("Active chat thread");
    const transcript = await within(mainPane).findByRole("log", {
      name: /Transcript for/i,
    });

    // Emit ONLY hidden message wrappers for a turn -> no empty work-group strip should appear.
    act(() => {
      mock.emitSessionEvent("chat_attn_1", {
        org_id: "org_demo",
        session_id: "chat_attn_1",
        seq: 20,
        turn_id: "turn_wrappers_only",
        event_type: "tool_call_started",
        payload: {
          event_type: "tool_call_started",
          call_id: "wrap_u1",
          tool_name: "userMessage",
          summary: "Hello",
        },
        created_at: mock.nowIso,
      });
      mock.emitSessionEvent("chat_attn_1", {
        org_id: "org_demo",
        session_id: "chat_attn_1",
        seq: 21,
        turn_id: "turn_wrappers_only",
        event_type: "tool_call_completed",
        payload: {
          event_type: "tool_call_completed",
          call_id: "wrap_a1",
          tool_name: "agentMessage",
          succeeded: true,
          summary: "Done",
        },
        created_at: mock.nowIso,
      });
    });

    expect(
      within(transcript).queryByRole("button", { name: /Worked|Working/i }),
    ).not.toBeInTheDocument();
    expect(
      within(transcript).queryByTestId("tool-card-wrap_u1"),
    ).not.toBeInTheDocument();
    expect(
      within(transcript).queryByTestId("tool-card-wrap_a1"),
    ).not.toBeInTheDocument();

    // Emit a mix of hidden message wrappers + real tools (commandExecution, fileChange) + reasoning.
    act(() => {
      mock.emitSessionEvent("chat_attn_1", {
        org_id: "org_demo",
        session_id: "chat_attn_1",
        seq: 22,
        turn_id: "turn_real_work",
        event_type: "tool_call_completed",
        payload: {
          event_type: "tool_call_completed",
          call_id: "wrap_ignored",
          tool_name: "userMessage",
          succeeded: true,
        },
        created_at: mock.nowIso,
      });
      mock.emitSessionEvent("chat_attn_1", {
        org_id: "org_demo",
        session_id: "chat_attn_1",
        seq: 23,
        turn_id: "turn_real_work",
        event_type: "tool_call_completed",
        payload: {
          event_type: "tool_call_completed",
          call_id: "reason_1",
          tool_name: "reasoning",
          succeeded: true,
          summary: "Analyzing API contract before updating handler",
        },
        created_at: mock.nowIso,
      });
      mock.emitSessionEvent("chat_attn_1", {
        org_id: "org_demo",
        session_id: "chat_attn_1",
        seq: 24,
        turn_id: "turn_real_work",
        event_type: "tool_call_completed",
        payload: {
          event_type: "tool_call_completed",
          call_id: "cmd_1",
          tool_name: "commandExecution",
          succeeded: true,
          summary: "pnpm test",
        },
        created_at: mock.nowIso,
      });
      mock.emitSessionEvent("chat_attn_1", {
        org_id: "org_demo",
        session_id: "chat_attn_1",
        seq: 25,
        turn_id: "turn_real_work",
        event_type: "tool_call_completed",
        payload: {
          event_type: "tool_call_completed",
          call_id: "edit_1",
          tool_name: "fileChange",
          succeeded: true,
          summary: "src/app.ts (+4 -1)",
        },
        created_at: mock.nowIso,
      });
    });

    // Work group header accurately counts 2 tool calls and 1 reasoning (excluding userMessage).
    const summaryBtn = await within(transcript).findByRole("button", {
      name: /Worked · 2 tool calls · 1 reasoning/i,
    });
    await user.click(summaryBtn);

    expect(
      within(transcript).queryByTestId("tool-card-wrap_ignored"),
    ).not.toBeInTheDocument();

    const reasonCard = within(transcript).getByTestId("tool-card-reason_1");
    expect(within(reasonCard).getByText("Reasoning")).toBeInTheDocument();
    await user.click(
      within(reasonCard).getByRole("button", { name: "Details" }),
    );
    expect(
      within(reasonCard).getByText(
        "Analyzing API contract before updating handler",
      ),
    ).toBeInTheDocument();

    const cmdCard = within(transcript).getByTestId("tool-card-cmd_1");
    expect(within(cmdCard).getByText("Command")).toBeInTheDocument();

    const editCard = within(transcript).getByTestId("tool-card-edit_1");
    expect(within(editCard).getByText("File Edit")).toBeInTheDocument();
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
