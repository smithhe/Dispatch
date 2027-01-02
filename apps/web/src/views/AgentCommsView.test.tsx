import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import {
  createMemoryHistory,
  createRootRoute,
  createRouter,
  RouterProvider,
} from "@tanstack/react-router";
import {
  act,
  fireEvent,
  render,
  screen,
  waitFor,
  within,
} from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, onTestFinished, vi } from "vitest";
import {
  ApiError,
  type CommsEventsStreamOptions,
  type CommsRoomListParams,
  type DispatchApiClient,
} from "../api/client";
import { WorkspaceApiProvider } from "../api/workspace";
import { App } from "../App";
import { createCommsStreamHub } from "../lib/globalCommsStream";
import { makeQuestion } from "../test/agentQuestionFixture";
import {
  apiError,
  createDeferred,
  createFakeWorkspace,
  makeCommsEvent,
  makeCommsRoom,
  NOW,
} from "../test/fakeClient";
import { renderApp, renderWithClient } from "../test/renderWithClient";
import type {
  AgentChatEventItem,
  AgentChatMessageItem,
  AgentChatSessionSummary,
  AgentQuestionItem,
  AgentsTeamsResponse,
  CommsMessageItem,
  CommsParticipantItem,
  CommsRoomDetailResponse,
  CommsRoomSummary,
  CommsStreamEvent,
  CommsTurnItem,
  DashboardResponse,
  InboxCardItem,
  OrgChatStreamEvent,
} from "../types";
import { AgentCommsView } from "./AgentCommsView";

interface CommsTestHarness {
  client: DispatchApiClient;
  emitCommsEvent: (event: CommsStreamEvent) => void;
  emitCommsState: (state: "connecting" | "open" | "reconnecting" | "closed" | "error") => void;
  getAgentsState: () => AgentsTeamsResponse;
  getRoomDetail: (roomId: string) => CommsRoomDetailResponse | undefined;
  setRoomDetail: (roomId: string, detail: CommsRoomDetailResponse) => void;
  setChatMessages: (messages: AgentChatMessageItem[]) => void;
  setInboxCards: (cards: InboxCardItem[]) => void;
}

function createCommsMockHarness(): CommsTestHarness {
  const now = "2026-12-27T18:00:00Z";
  const earlier = "2026-12-27T17:30:00Z";
  const oldest = "2026-12-27T16:00:00Z";

  let agentsState: AgentsTeamsResponse = {
    org_id: "org_demo",
    teams: [
      {
        id: "team_eng",
        org_id: "org_demo",
        name: "Core Engineering",
        key: "ENG",
        agent_count: 3,
        lead_agent_id: "agent_lead",
      },
      {
        id: "team_qa",
        org_id: "org_demo",
        name: "Quality Assurance",
        key: "QA",
        agent_count: 2,
        lead_agent_id: "agent_qa_lead",
      },
    ],
    agents: [
      {
        id: "agent_ceo",
        org_id: "org_demo",
        team_id: "team_eng",
        team_name: "Core Engineering",
        name: "Chief Executive",
        role: "ceo",
        runtime: "codex",
        host_id: "host_local",
        host_name: "Local Host",
        host_status: "online",
        direct_report_ids: ["agent_lead"],
        status: "active",
        chat_autonomy_mode: "approval_required",
        presence: "idle",
        model: "gpt-5.3-codex",
        credential_grants: [],
        execution_permissions: [],
        tokens: [],
      },
      {
        id: "agent_lead",
        org_id: "org_demo",
        team_id: "team_eng",
        team_name: "Core Engineering",
        name: "Lead Engineer",
        role: "lead_engineer",
        runtime: "codex",
        host_id: "host_local",
        host_name: "Local Host",
        host_status: "online",
        reports_to: "agent_ceo",
        direct_report_ids: ["agent_worker"],
        status: "active",
        chat_autonomy_mode: "approval_required",
        presence: "busy",
        model: "gpt-5.3-codex",
        credential_grants: [],
        execution_permissions: [],
        tokens: [],
      },
      {
        id: "agent_worker",
        org_id: "org_demo",
        team_id: "team_eng",
        team_name: "Core Engineering",
        name: "Systems Engineer",
        role: "engineer",
        runtime: "codex",
        host_id: "host_local",
        host_name: "Local Host",
        host_status: "online",
        reports_to: "agent_lead",
        direct_report_ids: [],
        status: "active",
        chat_autonomy_mode: "approval_required",
        presence: "idle",
        model: "gpt-5.3-codex",
        credential_grants: [],
        execution_permissions: [],
        tokens: [],
      },
      {
        id: "agent_qa_lead",
        org_id: "org_demo",
        team_id: "team_qa",
        team_name: "Quality Assurance",
        name: "QA Lead",
        role: "qa",
        runtime: "antigravity",
        host_id: "host_local",
        host_name: "Local Host",
        host_status: "online",
        reports_to: "agent_ceo",
        direct_report_ids: ["agent_qa_auto"],
        status: "active",
        chat_autonomy_mode: "approval_required",
        presence: "idle",
        model: "claude-sonnet-4-5",
        credential_grants: [],
        execution_permissions: [],
        tokens: [],
      },
      {
        id: "agent_qa_auto",
        org_id: "org_demo",
        team_id: "team_qa",
        team_name: "Quality Assurance",
        name: "QA Specialist",
        role: "qa",
        runtime: "antigravity",
        host_id: "host_local",
        host_name: "Local Host",
        host_status: "online",
        reports_to: "agent_qa_lead",
        direct_report_ids: [],
        status: "active",
        chat_autonomy_mode: "approval_required",
        presence: "idle",
        model: "claude-sonnet-4-5",
        credential_grants: [],
        execution_permissions: [],
        tokens: [],
      },
    ],
  };

  const roomsById = new Map<string, CommsRoomDetailResponse>();

  const activeParticipants: CommsParticipantItem[] = [
    {
      room_id: "room_active_1",
      agent_id: "agent_lead",
      agent_name: "Lead Engineer",
      agent_role: "lead_engineer",
      team_id: "team_eng",
      team_name: "Core Engineering",
      is_team_lead: true,
      status: "active",
      invited_by_owner: true,
      joined_at: earlier,
    },
    {
      room_id: "room_active_1",
      agent_id: "agent_qa_lead",
      agent_name: "QA Lead",
      agent_role: "qa",
      team_id: "team_qa",
      team_name: "Quality Assurance",
      is_team_lead: true,
      status: "active",
      invited_by_agent_id: "agent_lead",
      invited_by_agent_name: "Lead Engineer",
      invited_by_owner: false,
      joined_at: earlier,
    },
    {
      room_id: "room_active_1",
      agent_id: "agent_ceo",
      agent_name: "Chief Executive",
      agent_role: "ceo",
      team_id: "team_eng",
      team_name: "Core Engineering",
      is_team_lead: false,
      status: "active",
      invited_by_owner: true,
      joined_at: earlier,
    },
  ];

  const activeSummary: CommsRoomSummary = {
    id: "room_active_1",
    org_id: "org_demo",
    title: "Release Readiness Sync",
    topic: "Verify schema migration and regression tests before release",
    kind: "cross_team",
    status: "active",
    created_by_owner: true,
    turn_count: 4,
    turn_limit: 20,
    participants: activeParticipants.map((p) => ({
      agent_id: p.agent_id,
      agent_name: p.agent_name,
      agent_role: p.agent_role,
      team_id: p.team_id,
      team_name: p.team_name,
      is_team_lead: p.is_team_lead,
      status: p.status,
    })),
    latest_message_preview: "Schema migration passed locally.",
    latest_message_sender: "Lead Engineer",
    latest_message_at: now,
    message_count: 2,
    active_turn_count: 1,
    created_at: earlier,
    updated_at: now,
  };

  roomsById.set("room_active_1", {
    room: activeSummary,
    participants: activeParticipants,
    messages: [
      {
        id: "rmsg_1",
        room_id: "room_active_1",
        seq: 1,
        sender_kind: "agent",
        sender_agent_id: "agent_lead",
        sender_name: "Lead Engineer",
        content: "Schema migration passed locally. Can QA verify smoke suite?",
        mentioned_agent_ids: ["agent_qa_lead"],
        model: "gpt-5.3-codex[reasoning_effort=high]",
        created_at: earlier,
      },
      {
        id: "rmsg_2",
        room_id: "room_active_1",
        seq: 2,
        sender_kind: "agent",
        sender_agent_id: "agent_qa_lead",
        sender_name: "QA Lead",
        content: "Smoke suite is green. Looping in leadership for sign-off.",
        mentioned_agent_ids: ["agent_ceo"],
        model: "claude-sonnet-4-5",
        created_at: now,
      },
    ],
    turns: [],
    events: [],
  });

  const pausedSummary: CommsRoomSummary = {
    id: "room_paused_limit",
    org_id: "org_demo",
    title: "Architecture Budget Review",
    topic: "Turn-capped design discussion",
    kind: "intra_team",
    status: "paused",
    pause_reason: "Turn limit reached (20 / 20)",
    created_by_owner: true,
    turn_count: 20,
    turn_limit: 20,
    participants: [
      {
        agent_id: "agent_lead",
        agent_name: "Lead Engineer",
        agent_role: "lead_engineer",
        team_id: "team_eng",
        team_name: "Core Engineering",
        is_team_lead: true,
        status: "active",
      },
      {
        agent_id: "agent_worker",
        agent_name: "Systems Engineer",
        agent_role: "engineer",
        team_id: "team_eng",
        team_name: "Core Engineering",
        is_team_lead: false,
        status: "active",
      },
    ],
    latest_message_preview: "Paused at turn limit.",
    latest_message_sender: "Systems Engineer",
    latest_message_at: earlier,
    message_count: 1,
    active_turn_count: 0,
    created_at: oldest,
    updated_at: earlier,
  };

  roomsById.set("room_paused_limit", {
    room: pausedSummary,
    participants: pausedSummary.participants.map((p) => ({
      ...p,
      room_id: "room_paused_limit",
      invited_by_owner: true,
      joined_at: oldest,
    })),
    messages: [
      {
        id: "rmsg_paused_1",
        room_id: "room_paused_limit",
        seq: 1,
        sender_kind: "agent",
        sender_agent_id: "agent_worker",
        sender_name: "Systems Engineer",
        content: "Awaiting budget extension to finalize cache design.",
        mentioned_agent_ids: ["agent_lead"],
        model: "gpt-5.3-codex",
        created_at: earlier,
      },
    ],
    turns: [],
    events: [],
  });

  const closedSummary: CommsRoomSummary = {
    id: "room_closed_1",
    org_id: "org_demo",
    title: "Legacy Incident Postmortem",
    topic: "Archived postmortem coordination",
    kind: "cross_team",
    status: "closed",
    created_by_owner: true,
    turn_count: 6,
    turn_limit: 20,
    participants: [
      {
        agent_id: "agent_lead",
        agent_name: "Lead Engineer",
        agent_role: "lead_engineer",
        team_id: "team_eng",
        team_name: "Core Engineering",
        is_team_lead: true,
        status: "active",
      },
    ],
    latest_message_preview: "Action items logged and closed.",
    latest_message_sender: "Lead Engineer",
    latest_message_at: oldest,
    message_count: 1,
    active_turn_count: 0,
    created_at: oldest,
    updated_at: oldest,
    closed_at: oldest,
  };

  roomsById.set("room_closed_1", {
    room: closedSummary,
    participants: [
      {
        room_id: "room_closed_1",
        agent_id: "agent_lead",
        agent_name: "Lead Engineer",
        agent_role: "lead_engineer",
        team_id: "team_eng",
        team_name: "Core Engineering",
        is_team_lead: true,
        status: "active",
        invited_by_owner: true,
        joined_at: oldest,
      },
    ],
    messages: [
      {
        id: "rmsg_closed_1",
        room_id: "room_closed_1",
        seq: 1,
        sender_kind: "agent",
        sender_agent_id: "agent_lead",
        sender_name: "Lead Engineer",
        content: "Postmortem action items logged and closed.",
        mentioned_agent_ids: [],
        created_at: oldest,
      },
    ],
    turns: [],
    events: [],
  });

  const chatSessions: AgentChatSessionSummary[] = [
    {
      id: "chat_1",
      org_id: "org_demo",
      agent_id: "agent_lead",
      agent_name: "Lead Engineer",
      agent_role: "lead_engineer",
      agent_runtime_kind: "codex",
      agent_status: "active",
      scope_kind: "workspace",
      title: "Release Planning Chat",
      status: "active",
      pinned: false,
      needs_attention: false,
      message_count: 1,
      last_message_at: now,
      latest_event_seq: 2,
      last_read_seq: 2,
      unread_count: 0,
      pending_approval_count: 0,
      created_at: earlier,
      updated_at: now,
    },
  ];

  let chatMessages: AgentChatMessageItem[] = [
    {
      id: "cmsg_1",
      session_id: "chat_1",
      seq: 1,
      role: "agent",
      status: "completed",
      content: "I opened a cross-team room with QA to coordinate verification.",
      created_at: now,
    },
  ];

  const chatEvents: AgentChatEventItem[] = [
    {
      org_id: "org_demo",
      session_id: "chat_1",
      seq: 2,
      event_type: "comms_room_opened",
      payload: {
        room_id: "room_active_1",
        title: "Release Readiness Sync",
        topic: "Verify schema migration",
        participant_agent_ids: ["agent_lead", "agent_qa_lead"],
      },
      created_at: now,
    },
  ];

  let inboxCards: InboxCardItem[] = [
    {
      id: "card_comms_1",
      org_id: "org_demo",
      product_id: "prod_alpha",
      product_name: "Alpha Platform",
      kind: "escalation_hold_resolution",
      status: "pending",
      title: "Approve rollout window from Release Readiness Sync",
      recommendation: "Approve tonight's staging rollout window.",
      why_you: "Agents escalated from multi-agent room for owner sign-off.",
      evidence: [],
      options: ["Approve window", "Defer until tomorrow"],
      impact: "Unblocks staging deployment.",
      after_your_answer: "Room resumes with owner decision.",
      is_unknown_outcome_hold: false,
      comms_room_id: "room_active_1",
      requested_by: "agent_lead",
      requested_by_name: "Lead Engineer",
      created_at: now,
    },
  ];

  const dashboard: DashboardResponse = {
    org_id: "org_demo",
    org_name: "Acme Dispatch",
    attention: {
      pending_decisions: 1,
      pending_questions: 0,
      blocked_tickets: 0,
      active_holds: 0,
      stopped_tickets: 0,
      stopped_projects: 0,
      total_attention_count: 1,
      items: [],
    },
    agent_pulse: {
      total_agents: 5,
      online: 5,
      busy: 1,
      idle: 4,
      offline: 0,
      by_runtime: [],
      active_executions: [],
    },
    active_projects: [],
    products: [],
    agents: [],
    stage_counts: [],
  };

  const commsStreamSubscribers: CommsEventsStreamOptions[] = [];
  let createdRoomCounter = 0;
  let postedMsgCounter = 100;

  const client = {
    getMeta: vi.fn(async () => ({
      service: "dispatch-server",
      version: "0.1.0",
      api_version: "v1",
      stages: [
        "backlog",
        "ready",
        "in_progress",
        "blocked",
        "in_review",
        "done",
      ],
      runtimes: ["codex", "antigravity", "cursor_cloud"],
      object_store_backend: "memory",
      oidc_configured: false,
    })),
    getDashboard: vi.fn(async () => dashboard),
    listAgentsAndTeams: vi.fn(async () => agentsState),
    listHosts: vi.fn(async () => ({
      org_id: "org_demo",
      hosts: [
        {
          id: "host_local",
          org_id: "org_demo",
          name: "Local Host",
          kind: "local",
          connection_status: "online",
          installed_runtimes: {
            codex: true,
            antigravity: true,
            cursor_cloud: false,
          },
          agent_count: 5,
          created_at: oldest,
          updated_at: now,
        },
      ],
    })),
    listAgentModels: vi.fn(async () => ({
      agent_id: "agent_lead",
      runtime_kind: "codex",
      host_id: "host_local",
      host_name: "Local Host",
      status: "ok",
      allowlist_active: false,
      models: [],
    })),
    getAgentAuth: vi.fn(async (agentId: string) => ({
      agent_id: agentId,
      runtime_kind: "codex",
      host_id: "host_local",
      host_name: "Local Host",
      host_status: "online",
      status: "connected",
      binary_found: true,
      has_saved_secret: false,
      supports_browser_auth: true,
    })),
    createAgent: vi.fn(async (body) => {
      const team = agentsState.teams.find((t) => t.id === body.team_id);
      const created: AgentsTeamsResponse["agents"][number] = {
        id: "agent_new_hire",
        org_id: "org_demo",
        team_id: body.team_id,
        team_name: team?.name ?? "Core Engineering",
        name: body.name,
        role: body.role,
        runtime: body.runtime_kind,
        host_id: body.host_id ?? "host_local",
        host_name: "Local Host",
        host_status: "online",
        reports_to: body.reports_to ?? undefined,
        direct_report_ids: [],
        status: "active",
        chat_autonomy_mode: body.chat_autonomy_mode ?? "approval_required",
        presence: "idle",
        credential_grants: [],
        execution_permissions: [],
        tokens: [],
      };
      agentsState = {
        ...agentsState,
        agents: [...agentsState.agents, created],
      };
      return created;
    }),
    updateAgentConfig: vi.fn(async (agentId, body) => {
      const existing = agentsState.agents.find((a) => a.id === agentId)!;
      const updated = {
        ...existing,
        name: body.name ?? existing.name,
        role: body.role ?? existing.role,
        reports_to: body.clear_reports_to
          ? undefined
          : (body.reports_to ?? existing.reports_to),
      };
      agentsState = {
        ...agentsState,
        agents: agentsState.agents.map((a) => (a.id === agentId ? updated : a)),
      };
      return updated;
    }),
    updateTeam: vi.fn(async (teamId, body) => {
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
    }),
    listInbox: vi.fn(async () => ({
      org_id: "org_demo",
      pending_count: inboxCards.length,
      resolved_count: 0,
      cards: inboxCards,
    })),
    listProducts: vi.fn(async () => ({ org_id: "org_demo", products: [] })),
    listProjects: vi.fn(async () => ({ org_id: "org_demo", projects: [] })),
    listTickets: vi.fn(async () => ({ org_id: "org_demo", tickets: [] })),
    listChatSessions: vi.fn(async () => ({
      org_id: "org_demo",
      sessions: chatSessions,
    })),
    getChatSession: vi.fn(async () => ({
      session: chatSessions[0]!,
      messages: chatMessages,
      turns: [],
      events: chatEvents,
      has_more_messages: false,
      context_usage: null,
      sub_agents: [],
    })),
    listChatTurns: vi.fn(async () => ({
      session_id: "chat_1",
      turns: [],
      has_more: false,
    })),
    listChatEvents: vi.fn(async () => ({
      session_id: "chat_1",
      events: chatEvents,
      latest_seq: 2,
    })),
    listChatSkills: vi.fn(async () => ({ commands: [], skills: [] })),
    listChatProviders: vi.fn(async () => ({ providers: [] })),
    listProviders: vi.fn(async () => ({ org_id: "org_demo", providers: [] })),
    markChatSessionRead: vi.fn(async () => ({
      session: chatSessions[0]!,
    })),
    openGlobalChatStream: vi.fn(() => ({ close: vi.fn() })),
    openChatSessionStream: vi.fn(() => ({ close: vi.fn() })),
    listCommsRooms: vi.fn(
      async (orgIdOrParams?: string | CommsRoomListParams) => {
        const params: CommsRoomListParams =
          typeof orgIdOrParams === "object" && orgIdOrParams !== null
            ? orgIdOrParams
            : { org_id: orgIdOrParams };
        let rooms = Array.from(roomsById.values())
          .map((d) => d.room)
          .sort((a, b) => Date.parse(b.updated_at) - Date.parse(a.updated_at));
        if (params.status) {
          rooms = rooms.filter((r) => r.status === params.status);
        }
        const limit = params.limit ?? 100;
        return {
          org_id: "org_demo",
          rooms: rooms.slice(0, limit),
        };
      },
    ),
    getCommsRoomDetail: vi.fn(async (roomId: string) => {
      const found = roomsById.get(roomId);
      if (!found) {
        throw new Error(`Room not found: ${roomId}`);
      }
      return found;
    }),
    createCommsRoom: vi.fn(async (body) => {
      createdRoomCounter += 1;
      const newId = `room_created_${createdRoomCounter}`;
      const selectedAgents = agentsState.agents.filter((a) =>
        body.participant_agent_ids.includes(a.id),
      );
      const uniqueTeams = new Set(selectedAgents.map((a) => a.team_id));
      const participants: CommsParticipantItem[] = selectedAgents.map((a) => ({
        room_id: newId,
        agent_id: a.id,
        agent_name: a.name,
        agent_role: a.role,
        team_id: a.team_id,
        team_name: a.team_name,
        is_team_lead: agentsState.teams.some((t) => t.lead_agent_id === a.id),
        status: a.status,
        invited_by_owner: true,
        joined_at: now,
      }));
      const summary: CommsRoomSummary = {
        id: newId,
        org_id: "org_demo",
        title: body.title,
        topic: body.topic ?? "",
        kind: uniqueTeams.size > 1 ? "cross_team" : "intra_team",
        status: "active",
        created_by_owner: true,
        turn_count: 0,
        turn_limit: body.turn_limit ?? 20,
        participants: participants.map((p) => ({
          agent_id: p.agent_id,
          agent_name: p.agent_name,
          agent_role: p.agent_role,
          team_id: p.team_id,
          team_name: p.team_name,
          is_team_lead: p.is_team_lead,
          status: p.status,
        })),
        message_count: body.initial_message ? 1 : 0,
        active_turn_count: 0,
        created_at: now,
        updated_at: now,
      };
      const messages: CommsMessageItem[] = body.initial_message
        ? [
            {
              id: `rmsg_init_${createdRoomCounter}`,
              room_id: newId,
              seq: 1,
              sender_kind: "owner",
              sender_name: "Owner",
              content: body.initial_message,
              mentioned_agent_ids: body.mentioned_agent_ids ?? [],
              created_at: now,
            },
          ]
        : [];
      const detail: CommsRoomDetailResponse = {
        room: summary,
        participants,
        messages,
        turns: [],
        events: [],
      };
      roomsById.set(newId, detail);
      return detail;
    }),
    postCommsRoomMessage: vi.fn(async (roomId: string, body) => {
      const existing = roomsById.get(roomId)!;
      postedMsgCounter += 1;
      const nextSeq =
        existing.messages.reduce((max, m) => Math.max(max, m.seq), 0) + 1;
      const msg: CommsMessageItem = {
        id: `rmsg_posted_${postedMsgCounter}`,
        room_id: roomId,
        seq: nextSeq,
        sender_kind: "owner",
        sender_name: "Owner",
        content: body.content,
        mentioned_agent_ids: body.mentioned_agent_ids ?? [],
        created_at: now,
      };
      const updatedRoom: CommsRoomSummary = {
        ...existing.room,
        status:
          existing.room.status === "needs_owner_input"
            ? "active"
            : existing.room.status,
        message_count: existing.room.message_count + 1,
        latest_message_preview: body.content,
        latest_message_sender: "Owner",
        latest_message_at: now,
        updated_at: now,
      };
      const updatedDetail: CommsRoomDetailResponse = {
        ...existing,
        room: updatedRoom,
        messages: [...existing.messages, msg],
      };
      roomsById.set(roomId, updatedDetail);
      return {
        room: updatedRoom,
        message: msg,
        enqueued_turns: [],
        auto_paused: false,
      };
    }),
    pauseCommsRoom: vi.fn(async (roomId: string) => {
      const existing = roomsById.get(roomId)!;
      const updatedRoom: CommsRoomSummary = {
        ...existing.room,
        status: "paused",
        pause_reason: "Paused by owner",
        active_turn_count: 0,
        updated_at: now,
      };
      roomsById.set(roomId, { ...existing, room: updatedRoom });
      return {
        room: updatedRoom,
        interrupted_active_turn: true,
        cancelled_queued_turns: 0,
      };
    }),
    continueCommsRoom: vi.fn(async (roomId: string) => {
      const existing = roomsById.get(roomId)!;
      const extendedLimit =
        existing.room.turn_count >= existing.room.turn_limit
          ? existing.room.turn_limit + 20
          : existing.room.turn_limit;
      const updatedRoom: CommsRoomSummary = {
        ...existing.room,
        status: "active",
        pause_reason: undefined,
        turn_limit: extendedLimit,
        updated_at: now,
      };
      roomsById.set(roomId, { ...existing, room: updatedRoom });
      return {
        room: updatedRoom,
        interrupted_active_turn: false,
        cancelled_queued_turns: 0,
      };
    }),
    closeCommsRoom: vi.fn(async (roomId: string) => {
      const existing = roomsById.get(roomId)!;
      const updatedRoom: CommsRoomSummary = {
        ...existing.room,
        status: "closed",
        active_turn_count: 0,
        closed_at: now,
        updated_at: now,
      };
      roomsById.set(roomId, { ...existing, room: updatedRoom });
      return {
        room: updatedRoom,
        interrupted_active_turn: false,
        cancelled_queued_turns: 0,
      };
    }),
    resolveCommsRoomApproval: vi.fn(
      async (roomId: string, cardId: string, body: { approve: boolean }) => ({
        room_id: roomId,
        decision_card_id: cardId,
        approved: body.approve,
        resolution: body.approve ? "approved" : "rejected",
      }),
    ),
    inviteCommsRoomParticipant: vi.fn(async (roomId: string, body) => {
      const existing = roomsById.get(roomId)!;
      const agent = agentsState.agents.find((a) => a.id === body.agent_id)!;
      const added: CommsParticipantItem = {
        room_id: roomId,
        agent_id: agent.id,
        agent_name: agent.name,
        agent_role: agent.role,
        team_id: agent.team_id,
        team_name: agent.team_name,
        is_team_lead: agentsState.teams.some(
          (t) => t.lead_agent_id === agent.id,
        ),
        status: agent.status,
        invited_by_owner: true,
        joined_at: now,
      };
      const updatedRoom: CommsRoomSummary = {
        ...existing.room,
        participants: [
          ...existing.room.participants,
          {
            agent_id: added.agent_id,
            agent_name: added.agent_name,
            agent_role: added.agent_role,
            team_id: added.team_id,
            team_name: added.team_name,
            is_team_lead: added.is_team_lead,
            status: added.status,
          },
        ],
      };
      roomsById.set(roomId, {
        ...existing,
        room: updatedRoom,
        participants: [...existing.participants, added],
      });
      return added;
    }),
    commsEventsStreamUrl: vi.fn(() => "/api/v1/comms/events/stream"),
    openCommsEventsStream: vi.fn((opts: CommsEventsStreamOptions) => {
      commsStreamSubscribers.push(opts);
      opts.onStateChange?.("open");
      return {
        close: vi.fn(() => {
          const idx = commsStreamSubscribers.indexOf(opts);
          if (idx >= 0) commsStreamSubscribers.splice(idx, 1);
        }),
      };
    }),
  } as unknown as DispatchApiClient;

  return {
    client,
    emitCommsEvent(event: CommsStreamEvent) {
      for (const sub of [...commsStreamSubscribers]) {
        sub.onEvent(event);
      }
    },
    emitCommsState(
      state: "connecting" | "open" | "reconnecting" | "closed" | "error",
    ) {
      for (const sub of [...commsStreamSubscribers]) {
        sub.onStateChange?.(state);
      }
    },
    getAgentsState: () => agentsState,
    getRoomDetail: (roomId: string) => roomsById.get(roomId),
    setRoomDetail: (roomId: string, detail: CommsRoomDetailResponse) => {
      roomsById.set(roomId, detail);
    },
    setChatMessages: (messages: AgentChatMessageItem[]) => {
      chatMessages = messages;
    },
    setInboxCards: (cards: InboxCardItem[]) => {
      inboxCards = cards;
    },
  };
}

/** The question whether to close the open room, if it is being asked. */
const closeConfirm = () =>
  screen.queryByRole("alertdialog", { name: "Close this room permanently?" });

/** Brings the default room up to one agent more than a message may mention. */
function addFourthParticipant(
  harness: ReturnType<typeof createCommsMockHarness>,
) {
  const detail = harness.getRoomDetail("room_active_1")!;
  harness.setRoomDetail("room_active_1", {
    ...detail,
    participants: [
      ...detail.participants,
      {
        ...detail.participants[0]!,
        agent_id: "agent_qa_auto",
        agent_name: "QA Specialist",
        agent_role: "qa",
        is_team_lead: false,
      },
    ],
  });
  return harness;
}

const TRANSCRIPT_HEIGHT = 400;

/** jsdom has no layout, so this clamps a transcript's `scrollTop` the way a browser does. */
function stubTranscriptLayout(log: HTMLElement) {
  const layout = { scrollHeight: 1000 };
  let top = 0;
  Object.defineProperties(log, {
    clientHeight: { configurable: true, get: () => TRANSCRIPT_HEIGHT },
    scrollHeight: { configurable: true, get: () => layout.scrollHeight },
    scrollTop: {
      configurable: true,
      get: () => top,
      set: (value: number) => {
        top = Math.max(
          0,
          Math.min(value, layout.scrollHeight - TRANSCRIPT_HEIGHT),
        );
      },
    },
  });
  return {
    layout,
    /** Scrolls as the reader would, which also announces it. */
    scrollTo(value: number) {
      log.scrollTop = value;
      fireEvent.scroll(log);
    },
  };
}

/** Places each notice card (40px tall) at an offset within the transcript content. */
function stubNoticeLayout(log: HTMLElement, offsetOf: (id: string) => number) {
  const scrollTo = vi.fn<(options: ScrollToOptions) => void>();
  const scrollIntoView = vi.fn();
  Object.defineProperty(log, "scrollTo", { value: scrollTo });
  const rect = vi
    .spyOn(Element.prototype, "getBoundingClientRect")
    .mockImplementation(function (this: Element) {
      return /^(turn|approval)-/.test(this.id)
        ? new DOMRect(0, 50 + offsetOf(this.id) - log.scrollTop, 300, 40)
        : new DOMRect(0, 50, 300, TRANSCRIPT_HEIGHT);
    });
  Object.defineProperty(Element.prototype, "scrollIntoView", {
    configurable: true,
    value: scrollIntoView,
  });
  onTestFinished(() => {
    rect.mockRestore();
    Reflect.deleteProperty(Element.prototype, "scrollIntoView");
  });
  return {
    scrollTo,
    /** Would scroll the page around the transcript as well. */
    scrollIntoView,
    /** Where each jump so far scrolled the transcript to. */
    targets: () => scrollTo.mock.calls.map(([options]) => options.top),
  };
}

/** The message, notice, or live reply in the transcript that holds this text. */
function articleWith(text: string | RegExp): HTMLElement {
  return screen
    .getAllByRole("article")
    .find((article) => within(article).queryByText(text) !== null)!;
}

/** The names in an open command or mention palette, without badges and descriptions. */
function paletteNames(palette: HTMLElement) {
  return within(palette)
    .queryAllByRole("option")
    .map((option) => within(option).getByText(/^[/@]/).textContent);
}

/** Checks that the elements come in this order, as a screen reader would read them. */
function expectInOrder(...elements: HTMLElement[]) {
  for (const [index, element] of elements.slice(1).entries()) {
    expect(
      elements[index]!.compareDocumentPosition(element) &
        Node.DOCUMENT_POSITION_FOLLOWING,
    ).toBeTruthy();
  }
}

describe("Agent Comms (/comms), Cross-View Jump Links, and Org Hierarchy Controls", () => {
  it("names each posted message after its sender", async () => {
    const harness = createCommsMockHarness();
    const detail = harness.getRoomDetail("room_active_1")!;
    const message = (
      seq: number,
      overrides: Partial<CommsMessageItem>,
    ): CommsMessageItem => ({
      id: `rmsg_named_${seq}`,
      room_id: "room_active_1",
      seq,
      sender_kind: "agent",
      content: "",
      mentioned_agent_ids: [],
      created_at: "2026-12-27T18:00:00Z",
      ...overrides,
    });
    harness.setRoomDetail("room_active_1", {
      ...detail,
      messages: [
        message(1, { sender_kind: "owner", content: "Is it ready?" }),
        message(2, {
          sender_agent_id: "agent_lead",
          sender_name: "Lead Engineer",
          content: "It is.",
        }),
        message(3, { sender_kind: "system", content: "The room was resumed." }),
      ],
      turns: [],
      events: [],
    });
    render(
      <App
        apiClient={harness.client}
        history={createMemoryHistory({
          initialEntries: ["/comms?room=room_active_1"],
        })}
      />,
    );

    for (const [name, content] of [
      ["You message", "Is it ready?"],
      ["Lead Engineer message", "It is."],
      ["System message", "The room was resumed."],
    ] as const) {
      expect(
        within(await screen.findByRole("article", { name })).getByText(content),
      ).toBeVisible();
    }
  });

  it("navigates to /comms with badge count, groups Needs Input / Active / Closed with Focus/Show all, highlights search, and creates a room", async () => {
    const user = userEvent.setup();
    const { client } = createCommsMockHarness();
    const history = createMemoryHistory({ initialEntries: ["/comms"] });

    render(<App apiClient={client} history={history} />);

    // The workspace header marks Rooms as current, with an attention badge (1 paused room)
    const nav = await screen.findByRole("navigation", {
      name: "Chat workspace sections",
    });
    const roomsLink = within(nav).getByRole("link", { name: /^Rooms/ });
    expect(roomsLink).toHaveAttribute("aria-current", "page");
    expect(
      await within(roomsLink).findByLabelText("1 room needs attention"),
    ).toHaveTextContent("1");

    // Left rail grouped sections: Needs Input / Paused, Active (with running spinner), collapsible Closed footer
    const needsGroup = await screen.findByRole("region", {
      name: "Needs Input / Paused",
    });
    expect(
      within(needsGroup).getByText("Architecture Budget Review"),
    ).toBeInTheDocument();

    const activeGroup = screen.getByRole("region", { name: "Active" });
    expect(
      within(activeGroup).getByText("Release Readiness Sync"),
    ).toBeInTheDocument();
    expect(
      within(activeGroup).getByLabelText("Agent turn running"),
    ).toBeInTheDocument();
    expect(within(activeGroup).getByText("4 / 20")).toBeInTheDocument();

    // Closed footer collapsed by default, expands on click
    const closedToggle = screen.getByRole("button", { name: /^Closed\s*1$/i });
    expect(closedToggle).toHaveAttribute("aria-expanded", "false");
    await user.click(closedToggle);
    expect(closedToggle).toHaveAttribute("aria-expanded", "true");
    expect(screen.getByText("Legacy Incident Postmortem")).toBeInTheDocument();

    // Focus Active rooms -> Show all restores groups
    await user.click(
      screen.getByRole("button", { name: "Focus Active rooms" }),
    );
    expect(
      screen.queryByRole("region", { name: "Needs Input / Paused" }),
    ).not.toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Show all rooms" }));
    expect(
      screen.getByRole("region", { name: "Needs Input / Paused" }),
    ).toBeInTheDocument();

    // Search highlights matching text and auto-expands Closed matches
    const searchInput = screen.getByRole("searchbox", {
      name: "Search rooms",
    });
    await user.type(searchInput, "Postmortem");
    const rooms = screen.getByRole("complementary", { name: "Agent rooms" });
    expect(
      within(rooms)
        .getAllByRole("mark")
        .map((mark) => mark.textContent),
    ).toEqual(["Postmortem"]);
    await user.clear(searchInput);

    // + New Room modal creates room and auto-focuses the room composer
    await user.click(screen.getByRole("button", { name: "New Room" }));
    const dialog = screen.getByRole("dialog", {
      name: "New Agent Room",
    });
    await user.type(
      within(dialog).getByLabelText("Room Title"),
      "Deployment Handshake",
    );
    await user.type(
      within(dialog).getByLabelText("Topic / Goal (optional)"),
      "Align on deployment checklist",
    );
    await user.click(within(dialog).getByText("Lead Engineer"));
    await user.click(within(dialog).getByText("QA Lead"));
    expect(within(dialog).getByText("Cross-Team")).toBeInTheDocument();
    await user.type(
      within(dialog).getByLabelText("Opening Message (optional)"),
      "@QA Lead kick us off",
    );
    expect(
      within(dialog).queryByRole("button", { name: /^@/ }),
    ).not.toBeInTheDocument();

    await user.click(
      within(dialog).getByRole("button", { name: "Create Room" }),
    );

    await waitFor(() => {
      expect(client.createCommsRoom).toHaveBeenCalledWith(
        expect.objectContaining({
          title: "Deployment Handshake",
          topic: "Align on deployment checklist",
          participant_agent_ids: ["agent_lead", "agent_qa_lead"],
          initial_message: "@QA Lead kick us off",
          mentioned_agent_ids: ["agent_qa_lead"],
        }),
      );
    });

    await waitFor(() => {
      expect(
        screen.getByRole("heading", { name: "Deployment Handshake" }),
      ).toBeInTheDocument();
      expect(screen.getByLabelText("Room message")).toHaveFocus();
    });
  });

  it("renders multi-agent transcript with role/team/model badges, @mentions, invite provenance, and live SSE streaming deltas + tools", async () => {
    const harness = createCommsMockHarness();
    const history = createMemoryHistory({
      initialEntries: ["/comms?room=room_active_1"],
    });

    render(<App apiClient={harness.client} history={history} />);

    // Header pills & participant strip with invite provenance and ALL-CAPS role labels
    const roomPane = await screen.findByRole("region", {
      name: "Agent communication room",
    });
    expect(
      await within(roomPane).findByRole("heading", {
        name: "Release Readiness Sync",
      }),
    ).toBeInTheDocument();
    expect(within(roomPane).getByText("Cross-Team")).toBeInTheDocument();
    expect(within(roomPane).getByText("Turn 4 / 20")).toBeInTheDocument();

    const strip = screen.getByLabelText("Room participants");
    expect(within(strip).getByText("QA")).toBeInTheDocument();
    expect(within(strip).getByText("CEO")).toBeInTheDocument();
    expect(
      within(strip).getByText("Invited by Lead Engineer"),
    ).toBeInTheDocument();
    expect(within(strip).getAllByText("Owner").length).toBeGreaterThanOrEqual(
      1,
    );

    // Transcript cards show formatted model badges & @mentions, with accessible live log semantics
    const transcript = screen.getByRole("log", {
      name: "Multi-agent transcript",
    });
    expect(transcript).toHaveAttribute("aria-live", "polite");
    expect(
      within(transcript).getByText("gpt-5.3-codex High"),
    ).toBeInTheDocument();
    expect(within(transcript).getByText("@QA Lead")).toBeInTheDocument();
    expect(
      within(transcript).getByText("@Chief Executive"),
    ).toBeInTheDocument();

    // Live SSE turn_started + tool_call_started + delta_text + turn_completed
    act(() => {
      harness.emitCommsEvent({
        org_id: "org_demo",
        room_id: "room_active_1",
        turn_id: "rturn_live_1",
        event_type: "turn_started",
        payload_json: {
          turn_id: "rturn_live_1",
          target_agent_id: "agent_ceo",
          target_agent_name: "Chief Executive",
          runtime_kind: "codex",
        },
        created_at: "2026-12-27T18:01:00Z",
      });
      harness.emitCommsEvent({
        org_id: "org_demo",
        room_id: "room_active_1",
        turn_id: "rturn_live_1",
        event_type: "tool_call_started",
        payload_json: {
          turn_id: "rturn_live_1",
          target_agent_id: "agent_ceo",
          call_id: "tc_1",
          tool_name: "get_board_summary",
          summary: "Checking open release tickets",
        },
        created_at: "2026-12-27T18:01:01Z",
      });
      harness.emitCommsEvent({
        org_id: "org_demo",
        room_id: "room_active_1",
        turn_id: "rturn_live_1",
        event_type: "delta_text",
        payload_json: {
          turn_id: "rturn_live_1",
          target_agent_id: "agent_ceo",
          delta: "Looks solid — ",
        },
        created_at: "2026-12-27T18:01:02Z",
      });
      harness.emitCommsEvent({
        org_id: "org_demo",
        room_id: "room_active_1",
        turn_id: "rturn_live_1",
        event_type: "delta_text",
        payload_json: {
          turn_id: "rturn_live_1",
          target_agent_id: "agent_ceo",
          delta: "approved for staging.",
        },
        created_at: "2026-12-27T18:01:03Z",
      });
    });

    const liveCard = await screen.findByLabelText(
      "Live response from Chief Executive",
    );
    expect(within(liveCard).getByText("get_board_summary")).toBeInTheDocument();
    expect(
      within(liveCard).getByText("Looks solid — approved for staging."),
    ).toBeInTheDocument();

    // Terminal message_posted + turn_completed clears live overlay and retains persisted message across refetch
    const persistedCeoMessage: CommsMessageItem = {
      id: "rmsg_final_ceo",
      room_id: "room_active_1",
      seq: 3,
      sender_kind: "agent",
      sender_agent_id: "agent_ceo",
      sender_name: "Chief Executive",
      content: "Looks solid — approved for staging.",
      mentioned_agent_ids: [],
      model: "gpt-5.3-codex",
      created_at: "2026-12-27T18:01:04Z",
    };
    const currentDetail = harness.getRoomDetail("room_active_1")!;
    harness.setRoomDetail("room_active_1", {
      ...currentDetail,
      messages: [...currentDetail.messages, persistedCeoMessage],
    });
    act(() => {
      harness.emitCommsEvent({
        org_id: "org_demo",
        room_id: "room_active_1",
        turn_id: "rturn_live_1",
        event_type: "message_posted",
        payload_json: {
          message: persistedCeoMessage,
        },
        created_at: "2026-12-27T18:01:04Z",
      });
      harness.emitCommsEvent({
        org_id: "org_demo",
        room_id: "room_active_1",
        turn_id: "rturn_live_1",
        event_type: "turn_completed",
        payload_json: { turn_id: "rturn_live_1" },
        created_at: "2026-12-27T18:01:05Z",
      });
    });

    await waitFor(() => {
      expect(
        screen.queryByLabelText("Live response from Chief Executive"),
      ).not.toBeInTheDocument();
      expect(
        within(transcript).getByText("Looks solid — approved for staging."),
      ).toBeInTheDocument();
    });
  });

  describe("sticky transcript scroll", () => {
    async function openRoom() {
      const harness = createCommsMockHarness();
      render(
        <App
          apiClient={harness.client}
          history={createMemoryHistory({
            initialEntries: ["/comms?room=room_active_1"],
          })}
        />,
      );
      await screen.findByText(/^Schema migration passed locally\. Can QA/);
      const log = screen.getByRole("log", { name: "Multi-agent transcript" });
      const { layout, scrollTo } = stubTranscriptLayout(log);
      scrollTo(600);

      let seq = 0;
      const emit = (
        event_type: CommsStreamEvent["event_type"],
        payload: Record<string, unknown>,
      ) => {
        seq += 1;
        act(() =>
          harness.emitCommsEvent({
            org_id: "org_demo",
            room_id: "room_active_1",
            turn_id: "rturn_scroll",
            seq,
            event_type,
            payload_json: {
              turn_id: "rturn_scroll",
              target_agent_id: "agent_ceo",
              target_agent_name: "Chief Executive",
              ...payload,
            },
            created_at: "2026-12-27T18:01:00Z",
          }),
        );
      };
      const postMessage = (content: string) => {
        const detail = harness.getRoomDetail("room_active_1")!;
        const message: CommsMessageItem = {
          id: `rmsg_${content}`,
          room_id: "room_active_1",
          seq: detail.messages.length + 1,
          sender_kind: "agent",
          sender_agent_id: "agent_ceo",
          sender_name: "Chief Executive",
          content,
          mentioned_agent_ids: [],
          created_at: "2026-12-27T18:01:04Z",
        };
        harness.setRoomDetail("room_active_1", {
          ...detail,
          messages: [...detail.messages, message],
        });
        emit("message_posted", { message });
      };
      return { harness, log, layout, scrollTo, emit, postMessage };
    }

    /** An ended turn of Chief Executive, which the transcript shows as a notice. */
    const endedTurn = (
      id: string,
      status: "failed" | "cancelled" | "interrupted",
      completedSecond?: number,
    ) => ({
      id,
      room_id: "room_active_1",
      triggered_by_message_id: "rmsg_1",
      target_agent_id: "agent_ceo",
      target_agent_name: "Chief Executive",
      status,
      created_at: "2026-12-27T18:00:00Z",
      completed_at: completedSecond
        ? `2026-12-27T18:00:${completedSecond}Z`
        : undefined,
    });
    /** Changes the turns the server reports, which the page learns from the next event. */
    const setTurns = (
      harness: CommsTestHarness,
      turns: ReturnType<typeof endedTurn>[],
    ) =>
      harness.setRoomDetail("room_active_1", {
        ...harness.getRoomDetail("room_active_1")!,
        turns,
      });

    it("follows live turns, tool cards and new messages while at the bottom", async () => {
      const { log, layout, emit, postMessage } = await openRoom();

      layout.scrollHeight = 1200;
      emit("turn_started", {});
      await screen.findByLabelText("Live response from Chief Executive");
      expect(log.scrollTop).toBe(800);

      layout.scrollHeight = 1300;
      emit("tool_call_started", { call_id: "tc_1", tool_name: "read_board" });
      await screen.findByText("read_board");
      expect(log.scrollTop).toBe(900);

      layout.scrollHeight = 1500;
      // A late scroll event after the content grew is not the reader leaving.
      fireEvent.scroll(log);
      emit("delta_text", { delta: "Streaming reply" });
      await screen.findByText("Streaming reply");
      expect(log.scrollTop).toBe(1100);

      layout.scrollHeight = 1700;
      postMessage("Final reply");
      await screen.findByText("Final reply");
      expect(log.scrollTop).toBe(1300);
    });

    it("leaves the reader alone when scrolled up and resumes at the bottom", async () => {
      const { log, layout, scrollTo, emit, postMessage } = await openRoom();
      scrollTo(200);

      layout.scrollHeight = 1300;
      emit("turn_started", {});
      emit("delta_text", { delta: "Unseen delta" });
      await screen.findByText("Unseen delta");
      expect(log.scrollTop).toBe(200);

      layout.scrollHeight = 1500;
      postMessage("Unseen message");
      await screen.findByText("Unseen message");
      expect(log.scrollTop).toBe(200);

      // Partway down is still reading history; within the threshold is not.
      scrollTo(900);
      layout.scrollHeight = 1600;
      postMessage("Still unseen");
      await screen.findByText("Still unseen");
      expect(log.scrollTop).toBe(900);

      scrollTo(1150);
      layout.scrollHeight = 1800;
      postMessage("Seen again");
      await screen.findByText("Seen again");
      expect(log.scrollTop).toBe(1400);
    });

    it("unpins on small upward trackpad scroll inside the pin zone and re-pins when scrolled back to bottom", async () => {
      const { log, layout, scrollTo, emit } = await openRoom();
      // Starts pinned at bottom: scrollHeight=1000, clientHeight=400, scrollTop=600.
      expect(log.scrollTop).toBe(600);

      // Scroll up by 20px (well inside the 64px pin threshold): must unpin immediately.
      scrollTo(580);

      // A follow-up same-position scroll event while still inside the 64px zone must NOT
      // silently re-pin the transcript before streaming text arrives.
      fireEvent.scroll(log);

      layout.scrollHeight = 1200;
      emit("turn_started", {});
      emit("delta_text", { delta: "First streamed chunk" });
      await screen.findByText("First streamed chunk");
      expect(log.scrollTop).toBe(580);

      layout.scrollHeight = 1350;
      emit("delta_text", { delta: " second streamed chunk" });
      await screen.findByText(/second streamed chunk/);
      expect(log.scrollTop).toBe(580);

      // Scrolling back down to the bottom re-pins so future streaming follows again.
      scrollTo(950);
      layout.scrollHeight = 1500;
      emit("delta_text", { delta: " third streamed chunk" });
      await screen.findByText(/third streamed chunk/);
      expect(log.scrollTop).toBe(1100);
    });

    it("snaps to the bottom when the owner sends a message", async () => {
      const { log, layout, scrollTo } = await openRoom();
      const user = userEvent.setup();
      scrollTo(100);
      await user.type(
        screen.getByRole("textbox", { name: "Room message" }),
        "On it",
      );
      expect(log.scrollTop).toBe(100);

      layout.scrollHeight = 1200;
      await user.click(screen.getByRole("button", { name: "Send" }));
      await within(log).findByText("On it");
      expect(log.scrollTop).toBe(800);
    });

    it("shows a header pill for pending approvals that jumps to each card", async () => {
      const { log, emit } = await openRoom();
      const pill = () =>
        screen.queryByRole("button", { name: /^Jump to pending approval/ });
      emit("turn_started", {});
      expect(pill()).not.toBeInTheDocument();

      emit("approval_requested", {
        decision_card_id: "card_a",
        action: "run_tests",
        summary: "Run the smoke suite",
        backed_by_inbox: false,
      });
      expect(pill()).toHaveTextContent(/^1 Approval Pending$/);
      // It stays put in the header while the card scrolls with the transcript.
      expect(log).not.toContainElement(pill());

      const offsets: Record<string, number> = {
        "approval-card_a": 300,
        "approval-card_b": 500,
      };
      const jumps = stubNoticeLayout(log, (id) => offsets[id]!);
      fireEvent.click(pill()!);
      expect(jumps.targets()).toEqual([120]);

      emit("approval_requested", {
        decision_card_id: "card_b",
        action: "edit_code",
        summary: "Patch the migration",
        backed_by_inbox: false,
      });
      expect(pill()).toHaveTextContent(/^2 Approvals Pending$/);
      fireEvent.click(pill()!);
      fireEvent.click(pill()!);
      expect(jumps.targets()).toEqual([120, 320, 120]);
      expect(jumps.scrollIntoView).not.toHaveBeenCalled();

      for (const id of ["card_a", "card_b"]) {
        emit("approval_resolved", {
          decision_card_id: id,
          approved: true,
          resolution: "approved",
        });
      }
      expect(pill()).not.toBeInTheDocument();
    });

    it("shows header pills for failed and cancelled turns that jump to and cycle through them", async () => {
      const { harness, log, emit } = await openRoom();
      const showTurns = (...turns: ReturnType<typeof endedTurn>[]) => {
        setTurns(harness, turns);
        emit("turn_cancelled", {});
      };
      const errorPill = () =>
        screen.queryByRole("button", { name: /^Jump to failed turn/ });
      const cancelledPill = () =>
        screen.queryByRole("button", { name: /^Jump to cancelled turn/ });
      expect(errorPill()).not.toBeInTheDocument();
      expect(cancelledPill()).not.toBeInTheDocument();

      showTurns(endedTurn("rturn_f_old", "failed", 10));
      await waitFor(() => expect(errorPill()).toHaveTextContent(/^1 Error$/));
      expect(cancelledPill()).not.toBeInTheDocument();

      // Listed out of order: the pills follow completion time, not response order.
      showTurns(
        endedTurn("rturn_f_new", "failed", 30),
        endedTurn("rturn_c_new", "cancelled", 40),
        endedTurn("rturn_f_old", "failed", 10),
        endedTurn("rturn_c_old", "cancelled", 20),
      );
      await waitFor(() => expect(errorPill()).toHaveTextContent(/^2 Errors$/));
      expect(cancelledPill()).toHaveTextContent(/^2 Cancelled$/);
      expect(log).not.toContainElement(errorPill());
      expect(errorPill()).toHaveAccessibleName("Jump to failed turn (2 failed)");
      expect(cancelledPill()).toHaveAccessibleName(
        "Jump to cancelled turn (2 cancelled)",
      );

      const offsets: Record<string, number> = {
        "turn-rturn_f_old": 100,
        "turn-rturn_c_old": 300,
        "turn-rturn_f_new": 500,
        "turn-rturn_c_new": 600,
        "turn-rturn_f_newest": 700,
        "turn-rturn_f_latest": 750,
      };
      const jumps = stubNoticeLayout(log, (id) => offsets[id]!);
      fireEvent.click(errorPill()!);
      fireEvent.click(errorPill()!);
      fireEvent.click(cancelledPill()!);
      fireEvent.click(errorPill()!);
      fireEvent.click(cancelledPill()!);
      // Centred: offset - (400 - 40) / 2, clamped to the scrollable range.
      expect(jumps.targets()).toEqual([320, 0, 420, 320, 120]);
      expect(jumps.scrollTo).toHaveBeenCalledWith({
        top: 320,
        behavior: "smooth",
      });
      expect(jumps.scrollIntoView).not.toHaveBeenCalled();

      // Both failed turns were visited; a newer one is still the next stop.
      fireEvent.click(errorPill()!);
      expect(jumps.targets().at(-1)).toBe(0);
      showTurns(
        endedTurn("rturn_f_old", "failed", 10),
        endedTurn("rturn_f_new", "failed", 30),
        endedTurn("rturn_f_newest", "failed", 50),
      );
      await waitFor(() => expect(errorPill()).toHaveTextContent(/^3 Errors$/));
      fireEvent.click(errorPill()!);
      expect(jumps.targets().at(-1)).toBe(520);
      fireEvent.click(errorPill()!);
      expect(jumps.targets().at(-1)).toBe(320);
      // Stopped on the middle one: a new arrival must not step back to the oldest.
      showTurns(
        endedTurn("rturn_f_old", "failed", 10),
        endedTurn("rturn_f_new", "failed", 30),
        endedTurn("rturn_f_newest", "failed", 50),
        endedTurn("rturn_f_latest", "failed", 55),
      );
      await waitFor(() => expect(errorPill()).toHaveTextContent(/^4 Errors$/));
      fireEvent.click(errorPill()!);
      expect(jumps.targets().at(-1)).toBe(570);
    });

    it("stays unpinned through a notice jump that lands near the bottom, until the reader scrolls", async () => {
      const { harness, log, layout, scrollTo, emit, postMessage } =
        await openRoom();
      setTurns(harness, [endedTurn("rturn_low", "failed", 10)]);
      emit("turn_cancelled", {});
      const pill = await screen.findByRole("button", {
        name: /^Jump to failed turn/,
      });
      const jumps = stubNoticeLayout(log, () => 950);
      const now = vi.spyOn(performance, "now").mockReturnValue(10_000);
      try {
        scrollTo(200);
        fireEvent.click(pill);
        expect(jumps.scrollTo).toHaveBeenLastCalledWith({
          top: 600,
          behavior: "smooth",
        });
        expect(jumps.scrollIntoView).not.toHaveBeenCalled();

        // Smooth-scroll frames, through the pin zone down to the very bottom.
        for (const top of [210, 560, 599, 600]) scrollTo(top);
        layout.scrollHeight = 1200;
        postMessage("During the jump");
        await within(log).findByText("During the jump");
        expect(log.scrollTop).toBe(600);

        // A stray event after the jump has settled is not the reader either.
        layout.scrollHeight = 1000;
        now.mockReturnValue(20_000);
        fireEvent.scroll(log);
        layout.scrollHeight = 1300;
        postMessage("After the jump");
        await within(log).findByText("After the jump");
        expect(log.scrollTop).toBe(600);

        // Once the reader takes over mid-jump, reaching the bottom pins again.
        fireEvent.click(pill);
        fireEvent.wheel(log);
        scrollTo(900);
        layout.scrollHeight = 1500;
        postMessage("Reader is back");
        await within(log).findByText("Reader is back");
        expect(log.scrollTop).toBe(1100);
      } finally {
        now.mockRestore();
      }
    });

    it("ends a notice jump on scroll keys, but not on typing in an approval note", async () => {
      const { harness, log, layout, scrollTo, emit, postMessage } =
        await openRoom();
      setTurns(harness, [endedTurn("rturn_low", "interrupted")]);
      emit("approval_requested", {
        decision_card_id: "card_note",
        action: "run_tests",
        summary: "Run the suite",
      });
      const pill = await screen.findByRole("button", {
        name: "Jump to interrupted turn (1 interrupted)",
      });
      const note = screen.getByLabelText("Approval note for run tests");
      stubNoticeLayout(log, () => 950);
      const now = vi.spyOn(performance, "now").mockReturnValue(10_000);
      onTestFinished(() => now.mockRestore());

      // Still the jump's own scrolling, so reaching the bottom does not pin.
      scrollTo(200);
      fireEvent.click(pill);
      for (const key of ["a", " ", "ArrowUp", "Home"]) {
        fireEvent.keyDown(note, { key });
      }
      fireEvent.keyDown(log, { key: "Shift" });
      scrollTo(600);
      layout.scrollHeight = 1200;
      postMessage("While typing");
      await within(log).findByText("While typing");
      expect(log.scrollTop).toBe(600);

      // The jump aims at 800 but is stopped at 750; moving down from there pins.
      fireEvent.click(pill);
      log.scrollTop = 750;
      fireEvent.keyDown(log, { key: "PageDown" });
      scrollTo(760);
      layout.scrollHeight = 1500;
      postMessage("Reader took over");
      await within(log).findByText("Reader took over");
      expect(log.scrollTop).toBe(1100);
    });

    it("starts at the bottom again after switching rooms", async () => {
      const { scrollTo } = await openRoom();
      const user = userEvent.setup();
      const height = vi
        .spyOn(Element.prototype, "scrollHeight", "get")
        .mockReturnValue(900);
      try {
        scrollTo(100);
        await user.click(
          screen.getByRole("button", { name: /Architecture Budget Review/ }),
        );
        await screen.findByRole("heading", {
          name: "Architecture Budget Review",
        });
        const nextLog = screen.getByRole("log", {
          name: "Multi-agent transcript",
        });
        expect(nextLog.scrollTop).toBe(900);

        // Back to a room whose detail is cached, so the transcript element is reused.
        nextLog.scrollTop = 100;
        fireEvent.scroll(nextLog);
        await user.click(
          screen.getByRole("button", { name: /Release Readiness Sync/ }),
        );
        await screen.findByRole("heading", { name: "Release Readiness Sync" });
        expect(
          screen.getByRole("log", { name: "Multi-agent transcript" }).scrollTop,
        ).toBe(900);
      } finally {
        height.mockRestore();
      }
    });
  });

  describe("inline approval cards", () => {
    type EventInput = {
      seq: number;
      event_type: CommsStreamEvent["event_type"];
      payload: Record<string, unknown>;
      created_at?: string;
    };
    const event = ({ seq, event_type, payload, created_at }: EventInput) => ({
      org_id: "org_demo",
      room_id: "room_active_1",
      turn_id: "rturn_ap",
      seq,
      event_type,
      payload_json: {
        turn_id: "rturn_ap",
        target_agent_id: "agent_ceo",
        ...payload,
      },
      created_at: created_at ?? "2026-12-27T17:45:00Z",
    });
    const requested = (overrides: Record<string, unknown> = {}) =>
      event({
        seq: 11,
        event_type: "approval_requested",
        payload: {
          decision_card_id: "card_ap",
          action: "run_tests",
          summary: "Run the full regression suite",
          repository: "example/service",
          backed_by_inbox: true,
          ...overrides,
        },
      });
    const resolved = (seq: number, payload: Record<string, unknown>) =>
      event({ seq, event_type: "approval_resolved", payload });

    async function openWith(
      events: ReturnType<typeof event>[],
      status: "running" | "completed" | "failed" = "running",
    ) {
      const harness = createCommsMockHarness();
      const invalidate = vi.spyOn(QueryClient.prototype, "invalidateQueries");
      onTestFinished(() => invalidate.mockRestore());
      let inboxChecked = 0;
      const setRoom = (
        nextEvents: ReturnType<typeof event>[],
        nextStatus: typeof status,
      ) =>
        harness.setRoomDetail("room_active_1", {
          ...harness.getRoomDetail("room_active_1")!,
          turns: [
            {
              id: "rturn_ap",
              room_id: "room_active_1",
              triggered_by_message_id: "rmsg_1",
              target_agent_id: "agent_ceo",
              target_agent_name: "Chief Executive",
              status: nextStatus,
              created_at: "2026-12-27T17:40:00Z",
              started_at: "2026-12-27T17:40:00Z",
              ...(nextStatus === "running"
                ? {}
                : { completed_at: "2026-12-27T17:50:00Z" }),
            },
          ],
          events: nextEvents,
        });
      setRoom(events, status);
      render(
        <App
          apiClient={harness.client}
          history={createMemoryHistory({
            initialEntries: ["/comms?room=room_active_1"],
          })}
        />,
      );
      await screen.findByText(/^Schema migration passed locally\. Can QA/);
      const emit = (ev: ReturnType<typeof event>) =>
        act(() => harness.emitCommsEvent(ev));
      return {
        harness,
        setRoom,
        /** Reloads the running room with these persisted events. */
        refetch: async (nextEvents: ReturnType<typeof event>[]) => {
          setRoom(nextEvents, "running");
          const getDetail = vi.mocked(harness.client.getCommsRoomDetail);
          const calls = getDetail.mock.calls.length;
          emit(event({ seq: 30, event_type: "turn_queued", payload: {} }));
          await waitFor(() =>
            expect(getDetail.mock.calls.length).toBeGreaterThan(calls),
          );
          const queryClient = invalidate.mock.contexts.at(-1) as QueryClient;
          const queryKey = ["comms-room-detail", "room_active_1"];
          await act(async () => {
            // Settle this fetch, and any that an earlier emit superseded.
            await Promise.allSettled(
              getDetail.mock.results.map(({ value }) => value),
            );
            await vi.waitFor(() => {
              expect(queryClient.isFetching({ queryKey })).toBe(0);
              expect(
                queryClient.getQueryData<CommsRoomDetailResponse>(queryKey)
                  ?.events,
              ).toEqual(nextEvents);
            });
            // React Query notifies observers from a timer queued before this one.
            await new Promise((resolve) => setTimeout(resolve, 0));
          });
        },
        /** Whether Inbox queries were invalidated since last asked; /comms mounts none. */
        inboxRefreshed: () => {
          const isNew = invalidate.mock.calls
            .slice(inboxChecked)
            .some(([filters]) => filters?.queryKey?.[0] === "inbox");
          inboxChecked = invalidate.mock.calls.length;
          return isNew;
        },
        emit,
      };
    }
    const queryCard = () =>
      screen.queryByRole("region", { name: /^Approval request from/ });
    const inCard = () => within(queryCard()!);

    it("renders a persisted pending request inside the live turn, with an Inbox link", async () => {
      await openWith([requested()]);
      const live = screen.getByLabelText("Live response from Chief Executive");
      const card = within(live).getByRole("region", {
        name: "Approval request from Chief Executive: run tests",
      });
      expect(within(live).getByText("Awaiting Approval")).toBeInTheDocument();
      expect(within(live).queryByText("Responding…")).not.toBeInTheDocument();
      expect(within(card).getByText("Chief Executive")).toBeInTheDocument();
      expect(within(card).getByText("run tests")).toBeInTheDocument();
      expect(within(card).getByText("Approval Required")).toBeInTheDocument();
      expect(
        within(card).getByText("Run the full regression suite"),
      ).toBeInTheDocument();
      expect(within(card).getByText("example/service")).toBeInTheDocument();
      expect(
        within(card).getByRole("link", { name: "View in Inbox" }),
      ).toHaveAttribute("href", "/inbox?card=card_ap");
    });

    it("renders a live request without an Inbox link when no Inbox card backs it", async () => {
      const { emit, inboxRefreshed } = await openWith([]);
      emit(requested({ backed_by_inbox: false, repository: null }));
      expect(inCard().getByRole("button", { name: "Approve" })).toBeEnabled();
      expect(screen.queryByText("View in Inbox")).not.toBeInTheDocument();
      // A replay of the same event does not add a second card.
      emit(requested({ backed_by_inbox: false, repository: null }));
      expect(
        screen.getAllByRole("region", { name: /^Approval request from/ }),
      ).toHaveLength(1);
      expect(inboxRefreshed()).toBe(false);
      emit({ ...requested({ decision_card_id: "card_ap2" }), seq: 12 });
      expect(inboxRefreshed()).toBe(true);
    });

    it("approves, holding the buttons while in flight", async () => {
      const { harness } = await openWith([requested()]);
      let finish!: () => void;
      const resolve = vi.mocked(harness.client.resolveCommsRoomApproval);
      resolve.mockImplementationOnce(async (roomId, cardId) => {
        await new Promise<void>((done) => (finish = done));
        return {
          room_id: roomId,
          decision_card_id: cardId,
          approved: true,
          resolution: "approved",
        };
      });
      const user = userEvent.setup();
      await user.click(inCard().getByRole("button", { name: "Approve" }));
      expect(resolve).toHaveBeenCalledExactlyOnceWith(
        "room_active_1",
        "card_ap",
        { approve: true },
        "org_demo",
      );
      expect(
        inCard().getByRole("button", { name: "Resolving..." }),
      ).toBeDisabled();
      expect(inCard().getByRole("button", { name: "Reject" })).toBeDisabled();

      await act(async () => finish());
      expect(await inCard().findByText("Approved")).toBeInTheDocument();
      expect(inCard().queryByRole("button")).not.toBeInTheDocument();
      expect(screen.queryByText("1 Approval Pending")).not.toBeInTheDocument();
      expect(screen.getByText("Responding…")).toBeInTheDocument();
    });

    it("rejects with a note, and without one when left empty", async () => {
      const { harness, emit } = await openWith([requested()]);
      const resolve = vi.mocked(harness.client.resolveCommsRoomApproval);
      const user = userEvent.setup();
      await user.type(
        inCard().getByLabelText("Approval note for run tests"),
        "  Wait for the freeze to lift ",
      );
      await user.click(inCard().getByRole("button", { name: "Reject" }));
      expect(resolve).toHaveBeenLastCalledWith(
        "room_active_1",
        "card_ap",
        { approve: false, note: "Wait for the freeze to lift" },
        "org_demo",
      );
      expect(await inCard().findByText("Rejected")).toBeInTheDocument();
      expect(
        inCard().getByText("Reason: Wait for the freeze to lift"),
      ).toBeInTheDocument();

      emit({
        ...requested({ decision_card_id: "card_ap2", action: "edit_code" }),
        seq: 20,
      });
      await user.click(screen.getByRole("button", { name: "Reject" }));
      expect(resolve).toHaveBeenLastCalledWith(
        "room_active_1",
        "card_ap2",
        { approve: false },
        "org_demo",
      );
    });

    it("refreshes to the real outcome on 409 and shows other failures inline", async () => {
      const { harness, setRoom, inboxRefreshed } = await openWith([
        requested(),
      ]);
      const resolve = vi.mocked(harness.client.resolveCommsRoomApproval);
      const user = userEvent.setup();
      resolve.mockRejectedValueOnce(
        new ApiError(500, "internal", "Something broke on the server"),
      );
      await user.click(inCard().getByRole("button", { name: "Approve" }));
      expect(await inCard().findByRole("alert")).toHaveTextContent(
        "Something broke on the server",
      );
      expect(inCard().getByRole("button", { name: "Approve" })).toBeEnabled();

      expect(inboxRefreshed()).toBe(false);
      setRoom(
        [
          requested(),
          resolved(12, {
            decision_card_id: "card_ap",
            approved: false,
            resolution: "timed_out",
            reason: "No decision in time",
          }),
        ],
        "running",
      );
      resolve.mockRejectedValueOnce(
        new ApiError(409, "conflict", "already been resolved"),
      );
      await user.click(inCard().getByRole("button", { name: "Approve" }));
      expect(await inCard().findByText("Timed Out")).toBeInTheDocument();
      expect(inCard().queryByRole("alert")).not.toBeInTheDocument();
      expect(inboxRefreshed()).toBe(true);
    });

    it.each([
      { approved: true, resolution: "answered", label: "Approved" },
      { approved: false, resolution: "rejected", label: "Rejected" },
      { approved: false, resolution: "cancelled", label: "Cancelled" },
    ])(
      "settles the card on a live $resolution resolution and refreshes the Inbox",
      async ({ approved, resolution, label }) => {
        const { emit, inboxRefreshed } = await openWith([requested()]);
        emit(
          resolved(12, {
            decision_card_id: "card_ap",
            approved,
            resolution,
            reason: approved ? null : "Decided elsewhere",
          }),
        );
        expect(inCard().getByText(label)).toBeInTheDocument();
        expect(inCard().queryByRole("button")).not.toBeInTheDocument();
        expect(inCard().queryByRole("link")).not.toBeInTheDocument();
        expect(inboxRefreshed()).toBe(true);
      },
    );

    it("keeps a live outcome when the turn ends, moving the card before the reply", async () => {
      const { emit, setRoom } = await openWith([requested()]);
      emit(
        resolved(12, {
          decision_card_id: "card_ap",
          approved: true,
          resolution: "approved",
        }),
      );
      // The refetched room does not carry the resolution, only the ended turn.
      setRoom([requested()], "completed");
      emit(event({ seq: 13, event_type: "turn_completed", payload: {} }));
      await waitFor(() =>
        expect(
          screen.queryByLabelText("Live response from Chief Executive"),
        ).not.toBeInTheDocument(),
      );
      expect(inCard().getByText("Approved")).toBeInTheDocument();
      expectInOrder(
        screen.getByText(/^Schema migration passed locally\. Can QA/),
        queryCard()!,
        screen.getByText(/^Smoke suite is green\./),
      );
    });

    it("treats an unresolved request of an ended turn as cancelled", async () => {
      await openWith([requested()], "failed");
      expect(inCard().getByText("Cancelled")).toBeInTheDocument();
      expect(inCard().queryByRole("button")).not.toBeInTheDocument();
      expect(screen.queryByText("1 Approval Pending")).not.toBeInTheDocument();
    });

    const turnEnded = (
      event_type: "turn_completed" | "turn_failed" | "turn_interrupted" | "turn_cancelled",
    ) => event({ seq: 13, event_type, payload: {} });
    const failDetail = (harness: ReturnType<typeof createCommsMockHarness>) => {
      const getDetail = vi.mocked(harness.client.getCommsRoomDetail);
      const original = getDetail.getMockImplementation()!;
      getDetail.mockRejectedValue(new ApiError(503, "unavailable", "Offline"));
      getDetail.mockClear();
      return { getDetail, restore: () => getDetail.mockImplementation(original) };
    };

    it.each([
      "turn_completed",
      "turn_failed",
      "turn_interrupted",
      "turn_cancelled",
    ] as const)(
      "cancels a pending request on a live %s even when the refetch fails",
      async (eventType) => {
        const { harness, emit } = await openWith([]);
        const { getDetail } = failDetail(harness);
        emit(requested());
        expect(screen.getByText("1 Approval Pending")).toBeInTheDocument();

        emit(turnEnded(eventType));
        expect(screen.queryByText("1 Approval Pending")).not.toBeInTheDocument();
        expect(inCard().getByText("Cancelled")).toBeInTheDocument();
        expect(inCard().queryByRole("button")).not.toBeInTheDocument();
        expect(
          screen.queryByLabelText("Live response from Chief Executive"),
        ).not.toBeInTheDocument();
        await waitFor(() => expect(getDetail).toHaveBeenCalled());
        await act(async () => {});
        expect(inCard().getByText("Cancelled")).toBeInTheDocument();

        // An explicit resolution that arrives late still wins.
        emit(
          resolved(14, {
            decision_card_id: "card_ap",
            approved: false,
            resolution: "timed_out",
          }),
        );
        expect(inCard().getByText("Timed Out")).toBeInTheDocument();
      },
    );

    it.each([409, 404])(
      "locks the card after a %i until a refresh shows the outcome",
      async (status) => {
        const { harness, setRoom, inboxRefreshed } = await openWith([
          requested(),
        ]);
        const resolve = vi.mocked(harness.client.resolveCommsRoomApproval);
        resolve.mockRejectedValueOnce(
          new ApiError(status, "conflict", "No longer awaiting a decision"),
        );
        const { getDetail, restore } = failDetail(harness);
        const user = userEvent.setup();
        const expectLocked = async () => {
          await waitFor(() =>
            expect(
              inCard().getByRole("button", { name: "Refresh" }),
            ).toBeEnabled(),
          );
          expect(inCard().getByRole("alert")).toHaveTextContent(
            "No longer awaiting a decision",
          );
          expect(
            inCard().getByRole("button", { name: "Approve" }),
          ).toBeDisabled();
          expect(
            inCard().getByRole("button", { name: "Reject" }),
          ).toBeDisabled();
        };
        const refresh = () =>
          user.click(inCard().getByRole("button", { name: "Refresh" }));

        await user.click(inCard().getByRole("button", { name: "Approve" }));
        await expectLocked();
        const expectRefreshed = () => {
          expect(getDetail).toHaveBeenCalled();
          expect(inboxRefreshed()).toBe(true);
          getDetail.mockClear();
        };
        expectRefreshed();

        // Still failing.
        await refresh();
        await expectLocked();
        expectRefreshed();

        // Succeeds, but with a snapshot that is still pending.
        restore();
        await refresh();
        await expectLocked();
        expectRefreshed();

        setRoom(
          [
            requested(),
            resolved(12, {
              decision_card_id: "card_ap",
              approved: true,
              resolution: "approved",
            }),
          ],
          "running",
        );
        await refresh();
        expect(await inCard().findByText("Approved")).toBeInTheDocument();
        expect(inCard().queryByRole("alert")).not.toBeInTheDocument();
        expect(inCard().queryByRole("button")).not.toBeInTheDocument();
        expect(resolve).toHaveBeenCalledTimes(1);
      },
    );

    it("drops buffered approval state once the persisted room reflects it", async () => {
      const { emit, refetch } = await openWith([]);
      emit(requested());
      emit(
        resolved(12, {
          decision_card_id: "card_ap",
          approved: true,
          resolution: "approved",
        }),
      );
      expect(inCard().getByText("Approved")).toBeInTheDocument();
      // Not persisted yet, so the buffered events still show the card.
      await refetch([]);
      expect(inCard().getByText("Approved")).toBeInTheDocument();

      await refetch([
        requested(),
        resolved(12, {
          decision_card_id: "card_ap",
          approved: true,
          resolution: "approved",
        }),
      ]);
      expect(inCard().getByText("Approved")).toBeInTheDocument();
      // With nothing buffered, the card follows the persisted events alone.
      await refetch([]);
      await waitFor(() => expect(queryCard()).not.toBeInTheDocument());
    });

    it("keeps a live resolution newer than the persisted one until the room catches up", async () => {
      const { emit, refetch } = await openWith([]);
      const request = { ...requested(), seq: 9 };
      const approved = resolved(10, {
        decision_card_id: "card_ap",
        approved: true,
        resolution: "approved",
      });
      const cancelled = resolved(11, {
        decision_card_id: "card_ap",
        approved: false,
        resolution: "cancelled",
      });
      emit(request);
      emit(cancelled);
      expect(inCard().getByText("Cancelled")).toBeInTheDocument();

      // The refetched room only has the earlier, overridden resolution.
      await refetch([request, approved]);
      expect(inCard().getByText("Cancelled")).toBeInTheDocument();
      expect(inCard().queryByText("Approved")).not.toBeInTheDocument();

      await refetch([request, approved, cancelled]);
      expect(inCard().getByText("Cancelled")).toBeInTheDocument();
      // With seq 11 no longer buffered, the card follows the persisted events alone.
      await refetch([request, approved]);
      expect(await inCard().findByText("Approved")).toBeInTheDocument();
    });

    it("drops an unsequenced live resolution once one is persisted", async () => {
      const { emit, refetch } = await openWith([]);
      const request = { ...requested(), seq: 9 };
      const outcome = (approved: boolean, resolution: string) =>
        resolved(10, { decision_card_id: "card_ap", approved, resolution });
      emit(request);
      act(() => {
        const { seq: _seq, ...unsequenced } = outcome(false, "cancelled");
        emit(unsequenced as typeof request);
      });
      expect(inCard().getByText("Cancelled")).toBeInTheDocument();
      await refetch([request, outcome(true, "approved")]);
      expect(inCard().getByText("Approved")).toBeInTheDocument();
    });

    it("keeps every live request of the open room but bounds other rooms", async () => {
      const { harness } = await openWith([]);
      const { restore } = failDetail(harness);
      const emitRequests = (roomId: string) =>
        act(() => {
          for (let i = 0; i < 60; i += 1) {
            harness.emitCommsEvent({
              ...requested({ decision_card_id: `card_${roomId}_${i}` }),
              room_id: roomId,
              seq: 100 + i,
            });
          }
        });
      const user = userEvent.setup();
      emitRequests("room_active_1");
      emitRequests("room_paused_limit");
      expect(screen.getByText("60 Approvals Pending")).toBeInTheDocument();

      restore();
      await user.click(
        screen.getByRole("button", { name: /Architecture Budget Review/ }),
      );
      expect(
        await screen.findByText("50 Approvals Pending"),
      ).toBeInTheDocument();
    });

    it("leaves out silent auto-approvals but shows blocked actions", async () => {
      const auto = (seq: number, resolution: string) =>
        resolved(seq, { decision_card_id: null, approved: true, resolution });
      const { emit } = await openWith([
        auto(11, "auto_approved_comms_room_mcp"),
        auto(12, "auto_approved_read_only_inspection"),
      ]);
      emit(auto(13, "auto_approved_comms_room_mcp"));
      emit(auto(14, "auto_approved_read_only_inspection"));
      const cards = () =>
        screen.queryAllByRole("region", {
          name: /^(Approval request from|Blocked action for) /,
        });
      expect(cards()).toEqual([]);

      const blocked = resolved(15, {
        decision_card_id: null,
        approved: false,
        resolution: "blocked_requires_owner_approval",
        reason: "Owner approval is required before this action",
      });
      emit(blocked);
      emit(blocked);
      const notice = screen.getByRole("region", {
        name: "Blocked action for Chief Executive",
      });
      expect(within(notice).getByText("Blocked")).toBeInTheDocument();
      expect(
        within(notice).getByText(
          "Owner approval is required before this action",
        ),
      ).toBeInTheDocument();
      expect(within(notice).queryByRole("button")).not.toBeInTheDocument();
      expect(cards()).toEqual([notice]);
      expect(screen.queryByText("1 Approval Pending")).not.toBeInTheDocument();
    });
  });

  it("gives each agent its own speaker color across roster, repeat messages, and live turns, apart from the owner", async () => {
    const harness = createCommsMockHarness();
    const base = harness.getRoomDetail("room_active_1")!;
    harness.setRoomDetail("room_active_1", {
      ...base,
      messages: [
        ...base.messages,
        {
          id: "rmsg_owner",
          room_id: "room_active_1",
          seq: 3,
          sender_kind: "owner",
          content: "Owner chiming in.",
          mentioned_agent_ids: [],
          created_at: "2026-12-27T18:00:30Z",
        },
        {
          id: "rmsg_lead_again",
          room_id: "room_active_1",
          seq: 4,
          sender_kind: "agent",
          sender_agent_id: "agent_lead",
          sender_name: "Lead Engineer",
          content: "Second note from the lead.",
          mentioned_agent_ids: [],
          created_at: "2026-12-27T18:00:40Z",
        },
      ],
    });
    render(
      <App
        apiClient={harness.client}
        history={createMemoryHistory({
          initialEntries: ["/comms?room=room_active_1"],
        })}
      />,
    );

    const transcript = await screen.findByRole("log", {
      name: "Multi-agent transcript",
    });
    const roster = screen.getByRole("region", { name: "Room participants" });
    // A color has no role or name of its own; its numbered slot is all there is to compare.
    const speakerOf = (element: HTMLElement) =>
      /comms-speaker-\d+/.exec(element.className)?.[0];
    const cardColor = (text: string | RegExp) => speakerOf(articleWith(text));
    const chipColor = (name: string) =>
      speakerOf(
        within(roster).getByTitle((title) => title.startsWith(`${name} (`)),
      );

    const lead = cardColor(/Schema migration passed locally/);
    const qa = cardColor(/Smoke suite is green/);
    expect(lead).toBeDefined();
    expect(qa).toBeDefined();
    expect(qa).not.toBe(lead);
    expect(cardColor("Second note from the lead.")).toBe(lead);
    expect(chipColor("Lead Engineer")).toBe(lead);
    expect(chipColor("QA Lead")).toBe(qa);

    const ownerCard = within(transcript).getByRole("article", {
      name: "You message",
    });
    expect(ownerCard).toHaveTextContent("Owner chiming in.");
    expect(speakerOf(ownerCard)).toBeUndefined();

    act(() => {
      harness.emitCommsEvent({
        org_id: "org_demo",
        room_id: "room_active_1",
        turn_id: "rturn_color",
        event_type: "turn_started",
        payload_json: {
          turn_id: "rturn_color",
          target_agent_id: "agent_ceo",
          target_agent_name: "Chief Executive",
        },
        created_at: "2026-12-27T18:01:00Z",
      });
    });
    const ceo = speakerOf(
      await screen.findByLabelText("Live response from Chief Executive"),
    );
    expect(ceo).toBe(chipColor("Chief Executive"));
    expect(new Set([lead, qa, ceo]).size).toBe(3);
    expect(cardColor("Second note from the lead.")).toBe(lead);
  });

  it("supports owner controls (Pause, Continue +20 turns, Close, Invite) and human chime-in with max-3 @mention enforcement", async () => {
    const user = userEvent.setup();
    const harness = createCommsMockHarness();
    addFourthParticipant(harness);
    const { client } = harness;
    const history = createMemoryHistory({
      initialEntries: ["/comms?room=room_active_1"],
    });

    render(<App apiClient={client} history={history} />);

    expect(
      await screen.findByRole("heading", { name: "Release Readiness Sync" }),
    ).toBeInTheDocument();

    // Max-3 @mention enforcement in human chime-in composer
    const composer = screen.getByRole("form", { name: "Chime in to room" });
    const send = within(composer).getByRole("button", { name: "Send" });
    const input = within(composer).getByLabelText("Room message");
    await user.type(
      input,
      "@Lead Engineer, @qa lead, @Chief Executive and @QA Specialist: please run the final checklist.",
    );
    expect(
      screen.getByText("Mention at most 3 agents per message"),
    ).toBeVisible();
    expect(send).toBeDisabled();
    await user.keyboard("{Enter}");
    expect(client.postCommsRoomMessage).not.toHaveBeenCalled();

    await user.clear(input);
    await user.type(
      input,
      "@Lead Engineer, @qa lead, @Chief Executive: please run the final checklist.",
    );
    expect(
      screen.queryByText("Mention at most 3 agents per message"),
    ).not.toBeInTheDocument();
    await user.click(within(composer).getByRole("button", { name: "Send" }));

    await waitFor(() => {
      expect(client.postCommsRoomMessage).toHaveBeenCalledWith(
        "room_active_1",
        {
          content: "@Lead Engineer, @qa lead, @Chief Executive: please run the final checklist.",
          mentioned_agent_ids: ["agent_lead", "agent_qa_lead", "agent_ceo"],
        },
        { orgId: "org_demo" },
      );
    });

    // Invite participant modal
    await user.click(screen.getByRole("button", { name: "Invite Agent" }));
    const inviteDialog = screen.getByRole("dialog", {
      name: "Invite Agent to Room",
    });
    await user.selectOptions(
      within(inviteDialog).getByLabelText("Active Agent"),
      "agent_worker",
    );
    await user.click(
      within(inviteDialog).getByRole("button", { name: "Invite Agent" }),
    );
    await waitFor(() => {
      expect(client.inviteCommsRoomParticipant).toHaveBeenCalledWith(
        "room_active_1",
        { agent_id: "agent_worker" },
        { orgId: "org_demo" },
      );
    });

    // Pause active room
    await user.click(screen.getByRole("button", { name: "Pause" }));
    await waitFor(() => {
      expect(client.pauseCommsRoom).toHaveBeenCalledWith("room_active_1", {
        orgId: "org_demo",
      });
    });

    // Switch to turn-capped paused room -> Continue (+20 turns) extends budget to 40
    await user.click(screen.getByText("Architecture Budget Review"));
    expect(
      await screen.findByText("Turn limit reached (20 / 20)"),
    ).toBeInTheDocument();
    const banner = screen.getByLabelText("Room attention banner");
    await user.click(
      within(banner).getByRole("button", { name: "Continue (+20 turns)" }),
    );
    await waitFor(() => {
      expect(client.continueCommsRoom).toHaveBeenCalledWith(
        "room_paused_limit",
        { orgId: "org_demo" },
      );
    });
    expect(await screen.findByText("Turn 20 / 40")).toBeInTheDocument();

    // Close room
    await user.click(screen.getByRole("button", { name: "Close Room" }));
    await waitFor(() => {
      expect(client.closeCommsRoom).toHaveBeenCalledWith("room_paused_limit", {
        orgId: "org_demo",
      });
    });
    expect(
      await screen.findByText("This room is closed. Transcript is read-only."),
    ).toBeInTheDocument();
  });

  it("navigates to /comms?room=... from personal /chat comms_room_opened chip and Decision Inbox Open in Comms link", async () => {
    const user = userEvent.setup();
    const { client } = createCommsMockHarness();
    const history = createMemoryHistory({
      initialEntries: ["/chat?session=chat_1"],
    });

    render(<App apiClient={client} history={history} />);

    // Personal /chat displays compact jump chip for comms_room_opened event
    const chip = await screen.findByRole("link", {
      name: /Opened Agent Comms room: Release Readiness Sync/i,
    });
    expect(chip).toHaveAttribute("href", "/comms?room=room_active_1");
    await user.click(chip);

    // Navigates cleanly to /comms?room=room_active_1
    expect(
      await screen.findByRole("heading", { name: "Release Readiness Sync" }),
    ).toBeInTheDocument();
    expect(history.location.pathname).toBe("/comms");

    // Navigate to Decision Inbox and verify "Open in Comms →" link
    await user.click(screen.getByRole("link", { name: /^Inbox/ }));

    await user.click(
      await screen.findByRole("link", { name: "Open in Comms" }),
    );

    expect(
      await screen.findByRole("heading", { name: "Release Readiness Sync" }),
    ).toBeInTheDocument();
    expect(history.location.pathname).toBe("/comms");
  });

  it("supports Reports To in Hire Agent (defaulting to Team Lead) & Agent Settings (excluding cycles) and Team Lead updates on Team headers", async () => {
    const user = userEvent.setup();
    const { client } = createCommsMockHarness();
    const history = createMemoryHistory({ initialEntries: ["/agents"] });

    render(<App apiClient={client} history={history} />);

    // Team header shows Team Lead badge & editable selector
    const engSection = await screen.findByRole("region", {
      name: "Team Core Engineering",
    });
    expect(
      within(engSection).getByText("Team Lead: Lead Engineer"),
    ).toBeInTheDocument();

    const teamLeadSelect = within(engSection).getByLabelText(
      "Team Lead for Core Engineering",
    );
    await user.selectOptions(teamLeadSelect, "agent_worker");
    await waitFor(() => {
      expect(client.updateTeam).toHaveBeenCalledWith(
        "team_eng",
        { lead_agent_id: "agent_worker" },
        { orgId: "org_demo" },
      );
    });
    expect(
      await within(engSection).findByText("Team Lead: Systems Engineer"),
    ).toBeInTheDocument();

    // Hire Agent modal defaults Reports To to the selected team's lead_agent_id
    await user.click(screen.getByRole("button", { name: "Hire Agent" }));
    const hireDialog = screen.getByRole("dialog", { name: "Hire Agent" });
    const hireReportsTo = within(hireDialog).getByLabelText(
      "Reports To (optional)",
    ) as HTMLSelectElement;
    expect(hireReportsTo.value).toBe("agent_worker");

    // Switching team updates Reports To default to that team's lead
    await user.selectOptions(
      within(hireDialog).getByLabelText("Team"),
      "team_qa",
    );
    expect(hireReportsTo.value).toBe("agent_qa_lead");

    await user.type(within(hireDialog).getByLabelText("Name"), "QA Runner");
    await user.click(
      within(hireDialog).getByRole("button", { name: "Hire Agent" }),
    );

    await waitFor(() => {
      expect(client.createAgent).toHaveBeenCalledWith(
        expect.objectContaining({
          name: "QA Runner",
          team_id: "team_qa",
          reports_to: "agent_qa_lead",
        }),
      );
    });

    // Close the auto-opened settings dialog for the newly hired agent
    await user.click(
      within(
        await screen.findByRole("dialog", { name: "Agent Settings — QA Runner" }),
      ).getByRole("button", { name: "Close" }),
    );

    // Open Agent Settings for Lead Engineer: excludes self & descendant (agent_worker), and supports clearing reports_to
    const leadCard = screen.getByRole("article", {
      name: "Agent Lead Engineer",
    });
    await user.click(
      within(leadCard).getByRole("button", { name: "Configure" }),
    );
    const settingsDialog = await screen.findByRole("dialog", {
      name: "Agent Settings — Lead Engineer",
    });
    const reportsSelect = within(settingsDialog).getByLabelText(
      "Reports To",
    ) as HTMLSelectElement;
    const optionValues = Array.from(reportsSelect.options).map((o) => o.value);
    expect(optionValues).not.toContain("agent_lead");
    expect(optionValues).not.toContain("agent_worker");
    expect(optionValues).toContain("agent_ceo");
    expect(reportsSelect.value).toBe("agent_ceo");

    // Clear reports_to -> sends clear_reports_to: true
    await user.selectOptions(reportsSelect, "");
    await user.click(
      within(settingsDialog).getByRole("button", { name: "Save Config" }),
    );

    await waitFor(() => {
      expect(client.updateAgentConfig).toHaveBeenCalledWith(
        "agent_lead",
        expect.objectContaining({
          clear_reports_to: true,
        }),
      );
    });
  });

  it("isolates per-room drafts, @mentions, and errors across room switches, pins selection against SSE reorderings, and guards IME Enter", async () => {
    const user = userEvent.setup();
    const harness = createCommsMockHarness();

    // Add a second active room so we can switch between two active composers
    const roomBDetail: CommsRoomDetailResponse = {
      room: {
        id: "room_active_2",
        org_id: "org_demo",
        title: "Storage Migration Sync",
        topic: "Coordinate storage cutover",
        kind: "intra_team",
        status: "active",
        created_by_owner: true,
        turn_count: 1,
        turn_limit: 20,
        participants: [
          {
            agent_id: "agent_lead",
            agent_name: "Lead Engineer",
            agent_role: "lead_engineer",
            team_id: "team_eng",
            team_name: "Core Engineering",
            is_team_lead: true,
            status: "active",
          },
          {
            agent_id: "agent_worker",
            agent_name: "Systems Engineer",
            agent_role: "engineer",
            team_id: "team_eng",
            team_name: "Core Engineering",
            is_team_lead: false,
            status: "active",
          },
        ],
        message_count: 0,
        active_turn_count: 0,
        created_at: "2026-12-27T17:45:00Z",
        updated_at: "2026-12-27T17:45:00Z",
      },
      participants: [
        {
          room_id: "room_active_2",
          agent_id: "agent_lead",
          agent_name: "Lead Engineer",
          agent_role: "lead_engineer",
          team_id: "team_eng",
          team_name: "Core Engineering",
          is_team_lead: true,
          status: "active",
          invited_by_owner: true,
          joined_at: "2026-12-27T17:45:00Z",
        },
        {
          room_id: "room_active_2",
          agent_id: "agent_worker",
          agent_name: "Systems Engineer",
          agent_role: "engineer",
          team_id: "team_eng",
          team_name: "Core Engineering",
          is_team_lead: false,
          status: "active",
          invited_by_owner: true,
          joined_at: "2026-12-27T17:45:00Z",
        },
      ],
      messages: [],
      turns: [],
      events: [],
    };
    harness.setRoomDetail("room_active_2", roomBDetail);

    // Visit /comms without ?room= so initial selection is auto-pinned once rooms load
    const history = createMemoryHistory({
      initialEntries: ["/comms?room=room_active_1"],
    });
    render(<App apiClient={harness.client} history={history} />);

    expect(
      await screen.findByRole("heading", { name: "Release Readiness Sync" }),
    ).toBeInTheDocument();

    // Type a draft with an inline @mention in Room A
    const composerA = screen.getByRole("form", { name: "Chime in to room" });
    const inputA = within(composerA).getByLabelText("Room message");
    await user.type(inputA, "@Lead Engineer draft strictly for Room A");
    expect(inputA).toHaveValue("@Lead Engineer draft strictly for Room A");

    // IME composition Enter must NOT submit
    fireEvent.keyDown(inputA, { key: "Enter", isComposing: true });
    expect(harness.client.postCommsRoomMessage).not.toHaveBeenCalled();

    // SSE room_snapshot reorders Room B to the top of the list; selection must stay pinned on Room A
    act(() => {
      harness.emitCommsEvent({
        org_id: "org_demo",
        room_id: "room_active_2",
        event_type: "room_snapshot",
        payload_json: {
          room: {
            ...roomBDetail.room,
            updated_at: "2026-12-27T19:00:00Z",
          },
        },
        created_at: "2026-12-27T19:00:00Z",
      });
    });
    expect(
      screen.getByRole("heading", { name: "Release Readiness Sync" }),
    ).toBeInTheDocument();
    expect(screen.getByLabelText("Room message")).toHaveValue(
      "@Lead Engineer draft strictly for Room A",
    );

    // Switch to Room B: draft and mentions must be empty, and pressing Enter must NOT send Room A's draft!
    await user.click(screen.getByText("Storage Migration Sync"));
    expect(
      await screen.findByRole("heading", { name: "Storage Migration Sync" }),
    ).toBeInTheDocument();
    const composerB = screen.getByRole("form", { name: "Chime in to room" });
    const inputB = within(composerB).getByLabelText("Room message");
    expect(inputB).toHaveValue("");
    await user.click(inputB);
    await user.keyboard("{Enter}");
    expect(harness.client.postCommsRoomMessage).not.toHaveBeenCalled();

    // Type a separate draft in Room B, then switch back to Room A and verify Room A's draft & mention survived
    await user.type(inputB, "Room B note");
    await user.click(screen.getByText("Release Readiness Sync"));
    expect(
      await screen.findByRole("heading", { name: "Release Readiness Sync" }),
    ).toBeInTheDocument();
    expect(screen.getByLabelText("Room message")).toHaveValue(
      "@Lead Engineer draft strictly for Room A",
    );

    // In-flight send error in Room A stays scoped to Room A after switching to Room B
    let rejectRoomASend!: (err: Error) => void;
    vi.mocked(harness.client.postCommsRoomMessage).mockImplementationOnce(
      () =>
        new Promise((_resolve, reject) => {
          rejectRoomASend = reject;
        }),
    );
    await user.click(screen.getByRole("button", { name: "Send" }));
    expect(harness.client.postCommsRoomMessage).toHaveBeenCalledWith(
      "room_active_1",
      {
        content: "@Lead Engineer draft strictly for Room A",
        mentioned_agent_ids: ["agent_lead"],
      },
      { orgId: "org_demo" },
    );
    await user.click(screen.getByText("Storage Migration Sync"));
    expect(
      await screen.findByRole("heading", { name: "Storage Migration Sync" }),
    ).toBeInTheDocument();

    act(() => {
      rejectRoomASend(
        new ApiError(500, "internal_error", "Room A delivery failed"),
      );
    });
    // Room B must NOT display Room A's error and still keeps Room B's draft
    expect(
      screen.queryByText("Room A delivery failed"),
    ).not.toBeInTheDocument();
    expect(screen.getByLabelText("Room message")).toHaveValue("Room B note");

    // Switching back to Room A shows Room A's scoped error
    await user.click(screen.getByText("Release Readiness Sync"));
    expect(
      await screen.findByText("Room A delivery failed"),
    ).toBeInTheDocument();
  });

  it("hydrates mid-turn delta_text and tool cards from detail.events on reconnect without duplicating deltas by seq", async () => {
    const harness = createCommsMockHarness();
    const base = harness.getRoomDetail("room_active_1")!;
    harness.setRoomDetail("room_active_1", {
      ...base,
      turns: [
        {
          id: "rturn_mid_1",
          room_id: "room_active_1",
          triggered_by_message_id: "rmsg_2",
          target_agent_id: "agent_ceo",
          target_agent_name: "Chief Executive",
          status: "running",
          created_at: "2026-12-27T18:01:00Z",
          started_at: "2026-12-27T18:01:00Z",
        },
      ],
      events: [
        {
          org_id: "org_demo",
          room_id: "room_active_1",
          turn_id: "rturn_mid_1",
          seq: 10,
          event_type: "turn_started",
          payload_json: {
            turn_id: "rturn_mid_1",
            target_agent_id: "agent_ceo",
            target_agent_name: "Chief Executive",
          },
          created_at: "2026-12-27T18:01:00Z",
        },
        {
          org_id: "org_demo",
          room_id: "room_active_1",
          turn_id: "rturn_mid_1",
          seq: 11,
          event_type: "tool_call_started",
          payload_json: {
            turn_id: "rturn_mid_1",
            target_agent_id: "agent_ceo",
            call_id: "tc_mid_1",
            tool_name: "inspect_release_gate",
            summary: "Checking staging health",
          },
          created_at: "2026-12-27T18:01:01Z",
        },
        {
          org_id: "org_demo",
          room_id: "room_active_1",
          turn_id: "rturn_mid_1",
          seq: 12,
          event_type: "delta_text",
          payload_json: {
            turn_id: "rturn_mid_1",
            target_agent_id: "agent_ceo",
            delta: "Hydrated chunk one. ",
          },
          created_at: "2026-12-27T18:01:02Z",
        },
      ],
    });

    const history = createMemoryHistory({
      initialEntries: ["/comms?room=room_active_1"],
    });
    render(<App apiClient={harness.client} history={history} />);

    // Immediately hydrates accumulated text & tool card from persisted detail.events
    const liveCard = await screen.findByLabelText(
      "Live response from Chief Executive",
    );
    expect(
      within(liveCard).getByText("inspect_release_gate"),
    ).toBeInTheDocument();
    expect(within(liveCard).getByText("Hydrated chunk one.")).toBeInTheDocument();

    // Simulate SSE disconnect -> reconnect + duplicate seq 12 + fresh seq 13 & tool completion seq 14
    act(() => {
      harness.emitCommsState("reconnecting");
      harness.emitCommsState("open");
      harness.emitCommsEvent({
        org_id: "org_demo",
        room_id: "room_active_1",
        turn_id: "rturn_mid_1",
        seq: 12,
        event_type: "delta_text",
        payload_json: {
          turn_id: "rturn_mid_1",
          target_agent_id: "agent_ceo",
          delta: "Hydrated chunk one. ",
        },
        created_at: "2026-12-27T18:01:02Z",
      });
      harness.emitCommsEvent({
        org_id: "org_demo",
        room_id: "room_active_1",
        turn_id: "rturn_mid_1",
        seq: 13,
        event_type: "delta_text",
        payload_json: {
          turn_id: "rturn_mid_1",
          target_agent_id: "agent_ceo",
          delta: "Continued chunk two.",
        },
        created_at: "2026-12-27T18:01:03Z",
      });
      harness.emitCommsEvent({
        org_id: "org_demo",
        room_id: "room_active_1",
        turn_id: "rturn_mid_1",
        seq: 14,
        event_type: "tool_call_completed",
        payload_json: {
          turn_id: "rturn_mid_1",
          target_agent_id: "agent_ceo",
          call_id: "tc_mid_1",
          tool_name: "inspect_release_gate",
          succeeded: true,
          summary: "All checks green",
        },
        created_at: "2026-12-27T18:01:04Z",
      });
    });

    await waitFor(() => {
      expect(
        within(liveCard).getByText("Hydrated chunk one. Continued chunk two."),
      ).toBeInTheDocument();
      expect(within(liveCard).getByText("Done")).toBeInTheDocument();
      expect(within(liveCard).getByText("All checks green")).toBeInTheDocument();
    });
  });

  it("reconciles turn_cancelled SSE events, renders failed/cancelled turn errors, and retires stale SSE room snapshots on timestamp ties", async () => {
    const harness = createCommsMockHarness();
    const tieTimestamp = "2026-12-27T18:05:00Z";
    const history = createMemoryHistory({
      initialEntries: ["/comms?room=room_active_1"],
    });
    render(<App apiClient={harness.client} history={history} />);

    expect(
      await screen.findByRole("heading", { name: "Release Readiness Sync" }),
    ).toBeInTheDocument();

    // Emit live turn_started + SSE room_snapshot showing active_turn_count = 1 at tieTimestamp
    const base = harness.getRoomDetail("room_active_1")!;
    act(() => {
      harness.emitCommsEvent({
        org_id: "org_demo",
        room_id: "room_active_1",
        event_type: "room_snapshot",
        payload_json: {
          room: {
            ...base.room,
            active_turn_count: 1,
            updated_at: tieTimestamp,
          },
        },
        created_at: tieTimestamp,
      });
      harness.emitCommsEvent({
        org_id: "org_demo",
        room_id: "room_active_1",
        turn_id: "rturn_cancel_1",
        seq: 20,
        event_type: "turn_started",
        payload_json: {
          turn_id: "rturn_cancel_1",
          target_agent_id: "agent_ceo",
          target_agent_name: "Chief Executive",
        },
        created_at: tieTimestamp,
      });
    });

    expect(
      await screen.findByLabelText("Live response from Chief Executive"),
    ).toBeInTheDocument();

    // Backend marks turn cancelled & records a failed turn, and REST returns active_turn_count: 0 with SAME updated_at
    harness.setRoomDetail("room_active_1", {
      ...base,
      room: {
        ...base.room,
        active_turn_count: 0,
        updated_at: tieTimestamp,
      },
      turns: [
        {
          id: "rturn_fail_1",
          room_id: "room_active_1",
          triggered_by_message_id: "rmsg_1",
          target_agent_id: "agent_qa_lead",
          target_agent_name: "QA Lead",
          status: "failed",
          error_message: "Runtime provider quota exceeded",
          created_at: tieTimestamp,
          completed_at: tieTimestamp,
        },
        {
          id: "rturn_cancel_1",
          room_id: "room_active_1",
          triggered_by_message_id: "rmsg_2",
          target_agent_id: "agent_ceo",
          target_agent_name: "Chief Executive",
          status: "cancelled",
          error_message: "Room closed before turn started",
          created_at: tieTimestamp,
          completed_at: tieTimestamp,
        },
      ],
    });

    act(() => {
      harness.emitCommsEvent({
        org_id: "org_demo",
        room_id: "room_active_1",
        turn_id: "rturn_cancel_1",
        seq: 21,
        event_type: "turn_cancelled",
        payload_json: { turn_id: "rturn_cancel_1" },
        created_at: tieTimestamp,
      });
    });

    // Live overlay disappears, persisted failed & cancelled error notices appear, and stale running spinner clears on timestamp tie
    await waitFor(() => {
      expect(
        screen.queryByLabelText("Live response from Chief Executive"),
      ).not.toBeInTheDocument();
      expect(
        screen.getByText("Runtime provider quota exceeded"),
      ).toBeInTheDocument();
      expect(
        screen.getByText("Room closed before turn started"),
      ).toBeInTheDocument();
      expect(
        screen.queryByLabelText("Agent turn running"),
      ).not.toBeInTheDocument();
    });
  });

  it("keeps interrupted turns and failed tool calls in order, by exact name, and copyable", async () => {
    const user = userEvent.setup();
    const harness = createCommsMockHarness();
    const base = harness.getRoomDetail("room_active_1")!;
    const at = (minute: number) => `2026-12-27T18:0${minute}:00Z`;
    const message = (
      seq: number,
      content: string,
      changes: Partial<CommsMessageItem> = {},
    ): CommsMessageItem => ({
      id: `rmsg_${seq}`,
      room_id: "room_active_1",
      seq,
      sender_kind: "owner",
      content,
      created_at: at(seq * 2),
      ...changes,
    });
    const byAgent = {
      sender_kind: "agent",
      sender_agent_id: "agent_ceo",
      sender_name: "Chief Executive",
    } as const;
    const turn = (
      id: string,
      minute: number,
      status: "interrupted" | "completed",
    ) => ({
      id,
      room_id: "room_active_1",
      triggered_by_message_id: "rmsg_1",
      target_agent_id: "agent_ceo",
      target_agent_name: "Chief Executive",
      status,
      created_at: at(minute),
      completed_at: at(minute),
    });
    const event = (
      seq: number,
      minute: number,
      turn_id: string,
      event_type: string,
      payload_json: unknown,
    ) => ({
      org_id: "org_demo",
      room_id: "room_active_1",
      seq,
      turn_id,
      event_type,
      payload_json,
      created_at: at(minute),
    });
    const failure = (
      seq: number,
      minute: number,
      turnId: string,
      tool_name: string,
    ) =>
      event(seq, minute, turnId, "tool_call_completed", {
        call_id: `call_${seq}`,
        tool_name,
        succeeded: false,
        summary: `${tool_name} was refused`,
      });
    const listed = message(4, "Listed its own failure", {
      ...byAgent,
      tool_summary_json: {
        tools: [
          {
            tool_name: "MCP Tool ask_question",
            succeeded: false,
            summary: "MCP Tool ask_question was refused",
          },
        ],
      },
    });
    harness.setRoomDetail("room_active_1", {
      ...base,
      room: { ...base.room, active_turn_count: 0 },
      messages: [
        message(1, "Please coordinate."),
        message(2, "Any progress?"),
        message(3, "Recovered and posted", byAgent),
        listed,
      ],
      turns: [
        turn("rturn_stopped", 3, "interrupted"),
        turn("rturn_recovered", 6, "completed"),
        turn("rturn_listed", 8, "completed"),
      ],
      events: [
        failure(1, 3, "rturn_stopped", "MCP Tool open_agent_room"),
        failure(2, 5, "rturn_recovered", "post_room_message"),
        failure(3, 7, "rturn_listed", "MCP Tool ask_question"),
        event(4, 8, "rturn_listed", "message_posted", { message: listed }),
        // The same turn's failures that its message does not list.
        failure(5, 9, "rturn_listed", "post_room_message"),
        failure(6, 9, "rturn_listed", "open_agent_room"),
      ],
    });
    render(
      <App
        apiClient={harness.client}
        history={createMemoryHistory({
          initialEntries: ["/comms?room=room_active_1"],
        })}
      />,
    );
    const interrupted = await screen.findByRole("article", {
      name: "Interrupted turn for Chief Executive",
    });
    const recovered = screen.getByRole("group", {
      name: "1 tool call failed before Chief Executive finished",
    });
    const inOrder = [
      screen.getByText("Please coordinate."),
      interrupted,
      screen.getByText("Any progress?"),
      recovered,
      screen.getByText("Recovered and posted"),
      screen.getByText("Listed its own failure"),
    ];
    inOrder.slice(1).forEach((element, index) =>
      expect(
        inOrder[index]!.compareDocumentPosition(element) &
          Node.DOCUMENT_POSITION_FOLLOWING,
      ).toBeTruthy(),
    );

    expect(within(interrupted).getByText("Turn Interrupted")).toBeInTheDocument();
    expect(within(interrupted).getByText("open_agent_room")).toHaveAttribute(
      "title",
      "MCP Tool open_agent_room",
    );
    await user.click(
      within(interrupted).getByRole("button", { name: "Copy error details" }),
    );
    expect(await navigator.clipboard.readText()).toBe(
      [
        "Turn Interrupted: Agent turn was interrupted before it finished.",
        "Failed tool: open_agent_room - MCP Tool open_agent_room was refused",
        "Agent: Chief Executive",
        "Room: room_active_1",
        "Turn: rturn_stopped",
        `Time: ${at(3)}`,
      ].join("\n"),
    );

    expect(
      within(recovered).getByText("post_room_message was refused"),
    ).toBeInTheDocument();
    await user.click(
      within(recovered).getByRole("button", { name: "Copy error details" }),
    );
    expect(await navigator.clipboard.readText()).toContain(
      "Failed tool: post_room_message - post_room_message was refused",
    );
    // Shown once, on the message that already lists it.
    const card = articleWith("Listed its own failure");
    expect(screen.getAllByText("ask_question")).toEqual([
      within(card).getByText("ask_question"),
    ]);
    await user.click(
      within(card).getByRole("button", { name: "Copy error details" }),
    );
    expect(await navigator.clipboard.readText()).toContain("Turn: rturn_listed");
    const unlisted = screen.getByRole("group", {
      name: "2 tool calls failed before Chief Executive finished",
    });
    expect(
      within(unlisted).getByText("post_room_message was refused"),
    ).toBeInTheDocument();
    expect(
      within(unlisted).getByText("open_agent_room was refused"),
    ).toBeInTheDocument();
  });

  it("keeps a room action error until it is retried or dismissed", async () => {
    const user = userEvent.setup();
    const harness = createCommsMockHarness();
    const pause = vi.mocked(harness.client.pauseCommsRoom);
    pause.mockRejectedValueOnce(new ApiError(500, "internal", "Pause refused"));
    render(
      <App
        apiClient={harness.client}
        history={createMemoryHistory({
          initialEntries: ["/comms?room=room_active_1"],
        })}
      />,
    );
    await user.click(await screen.findByRole("button", { name: "Pause" }));
    const banner = await screen.findByRole("alert");
    expect(banner).toHaveTextContent("Pause refused");

    // Another action succeeding does not hide it.
    await user.type(screen.getByLabelText("Room message"), "Hello all{Enter}");
    await waitFor(() =>
      expect(screen.getByLabelText("Room message")).toHaveValue(""),
    );
    await user.click(
      within(screen.getByRole("alert")).getByRole("button", {
        name: "Copy error details",
      }),
    );
    expect(await navigator.clipboard.readText()).toMatch(
      /^Pause room failed: Pause refused\nRoom: room_active_1\nTime: /,
    );

    // Only a second attempt can be refused for a new reason.
    pause.mockRejectedValueOnce(new ApiError(500, "internal", "Refused again"));
    await user.click(screen.getByRole("button", { name: "Retry" }));
    expect(await screen.findByText("Refused again")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Dismiss error" }));
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
  });

  it("interleaves failed and cancelled turn notices with messages in chronological order", async () => {
    const harness = createCommsMockHarness();
    const base = harness.getRoomDetail("room_active_1")!;
    const at = (seconds: number) =>
      new Date(Date.parse("2026-12-27T18:00:00Z") + seconds * 1000).toISOString();
    const message = (
      seq: number,
      seconds: number,
      content: string,
    ): CommsMessageItem => ({
      id: `rmsg_order_${seq}`,
      room_id: "room_active_1",
      seq,
      sender_kind: "owner",
      content,
      mentioned_agent_ids: [],
      created_at: at(seconds),
    });
    harness.setRoomDetail("room_active_1", {
      ...base,
      room: { ...base.room, active_turn_count: 0 },
      messages: [
        message(1, 0, "Please review the rollout plan."),
        message(2, 30, "Owner Decision Card Response: Approved"),
      ],
      // Listed newest first, and created in the opposite order to completion.
      turns: [
        {
          id: "rturn_order_cancelled",
          room_id: "room_active_1",
          triggered_by_message_id: "rmsg_order_1",
          target_agent_id: "agent_ceo",
          target_agent_name: "Chief Executive",
          status: "cancelled",
          created_at: at(1),
          completed_at: at(20),
        },
        {
          id: "rturn_order_failed",
          room_id: "room_active_1",
          triggered_by_message_id: "rmsg_order_1",
          target_agent_id: "agent_qa_lead",
          target_agent_name: "QA Lead",
          status: "failed",
          created_at: at(2),
          completed_at: at(10),
        },
      ],
      events: [],
    });
    render(
      <App
        apiClient={harness.client}
        history={createMemoryHistory({
          initialEntries: ["/comms?room=room_active_1"],
        })}
      />,
    );

    const transcript = await screen.findByRole("log", {
      name: "Multi-agent transcript",
    });
    await within(transcript).findByText("Turn Failed");
    const cards = within(transcript).getAllByRole("article");
    expect(cards).toHaveLength(4);
    expect(cards[0]).toHaveTextContent("Please review the rollout plan.");
    expect(cards[1]).toHaveTextContent("Turn Failed");
    expect(cards[2]).toHaveTextContent("Turn Cancelled");
    expect(cards[3]).toHaveTextContent("Owner Decision Card Response: Approved");
  });

  it.each([
    {
      name: "same-millisecond messages, with an invalid completion time",
      messageTimes: ["2026-12-27T18:00:00.000Z", "2026-12-27T18:00:00.000Z"],
      created_at: "2026-12-27T18:00:00.000Z",
      completed_at: "not-a-date",
    },
    {
      name: "a creation time between messages when completion time is empty",
      messageTimes: ["2026-12-27T18:00:00Z", "2026-12-27T18:00:30Z"],
      created_at: "2026-12-27T18:00:10Z",
      completed_at: "",
    },
    {
      name: "a turn clock running behind its triggering message",
      messageTimes: ["2026-12-27T18:00:00Z", "2026-12-27T18:00:30Z"],
      created_at: "2026-12-27T17:59:00Z",
      completed_at: "2026-12-27T17:59:10Z",
    },
    {
      name: "message timestamps running backwards",
      messageTimes: ["2026-12-27T18:00:30Z", "2026-12-27T18:00:00Z"],
      created_at: "2026-12-27T18:00:10Z",
      completed_at: "2026-12-27T18:00:20Z",
    },
    {
      name: "no usable timestamps at all",
      messageTimes: ["", "not-a-date"],
      created_at: "",
      completed_at: "",
    },
  ])(
    "keeps a notice between its trigger and the next message given $name",
    async ({ messageTimes, created_at, completed_at }) => {
      const harness = createCommsMockHarness();
      const base = harness.getRoomDetail("room_active_1")!;
      const messages = messageTimes.map(
        (time, index): CommsMessageItem => ({
          id: `rmsg_causal_${index + 1}`,
          room_id: "room_active_1",
          seq: index + 1,
          sender_kind: "owner",
          content: `Causal message ${index + 1}`,
          mentioned_agent_ids: [],
          created_at: time,
        }),
      );
      harness.setRoomDetail("room_active_1", {
        ...base,
        room: { ...base.room, active_turn_count: 0 },
        messages: messages.reverse(),
        turns: [
          {
            id: "rturn_causal",
            room_id: "room_active_1",
            triggered_by_message_id: "rmsg_causal_1",
            target_agent_id: "agent_ceo",
            target_agent_name: "Chief Executive",
            status: "failed",
            created_at,
            completed_at,
          },
        ],
        events: [],
      });
      render(
        <App
          apiClient={harness.client}
          history={createMemoryHistory({
            initialEntries: ["/comms?room=room_active_1"],
          })}
        />,
      );
      const transcript = await screen.findByRole("log", {
        name: "Multi-agent transcript",
      });
      await within(transcript).findByText("Turn Failed");
      const cards = within(transcript).getAllByRole("article");
      expect(cards).toHaveLength(3);
      expect(cards[0]).toHaveTextContent("Causal message 1");
      expect(cards[1]).toHaveTextContent("Turn Failed");
      expect(cards[2]).toHaveTextContent("Causal message 2");
    },
  );

  it("queries status buckets independently so 100 newer closed rooms never hide an older escalation from nav badge or sidebar", async () => {
    const harness = createCommsMockHarness();
    const olderEscalated: CommsRoomSummary = {
      id: "room_old_escalation",
      org_id: "org_demo",
      title: "Older Production Escalation",
      topic: "Needs owner sign-off",
      kind: "cross_team",
      status: "needs_owner_input",
      pause_reason: "Escalated for owner decision",
      escalation_card_id: "card_comms_1",
      created_by_owner: true,
      turn_count: 3,
      turn_limit: 20,
      participants: [
        {
          agent_id: "agent_lead",
          agent_name: "Lead Engineer",
          agent_role: "lead_engineer",
          team_id: "team_eng",
          team_name: "Core Engineering",
          is_team_lead: true,
          status: "active",
        },
      ],
      message_count: 1,
      active_turn_count: 0,
      created_at: "2026-12-20T10:00:00Z",
      updated_at: "2026-12-20T10:00:00Z",
    };
    harness.setRoomDetail("room_old_escalation", {
      room: olderEscalated,
      participants: [
        {
          room_id: "room_old_escalation",
          agent_id: "agent_lead",
          agent_name: "Lead Engineer",
          agent_role: "lead_engineer",
          team_id: "team_eng",
          team_name: "Core Engineering",
          is_team_lead: true,
          status: "active",
          invited_by_owner: true,
          joined_at: "2026-12-20T10:00:00Z",
        },
      ],
      messages: [],
      turns: [],
      events: [],
    });

    // Add 105 newer closed rooms that would crowd out older rooms in an unscoped top-100 list
    for (let i = 0; i < 105; i += 1) {
      const id = `room_closed_bulk_${i}`;
      const ts = new Date(Date.parse("2026-12-27T19:00:00Z") + i * 1000).toISOString();
      harness.setRoomDetail(id, {
        room: {
          id,
          org_id: "org_demo",
          title: `Closed Bulk Room ${i}`,
          topic: "Done",
          kind: "intra_team",
          status: "closed",
          created_by_owner: true,
          turn_count: 2,
          turn_limit: 20,
          participants: [],
          message_count: 0,
          active_turn_count: 0,
          created_at: ts,
          updated_at: ts,
          closed_at: ts,
        },
        participants: [],
        messages: [],
        turns: [],
        events: [],
      });
    }

    const history = createMemoryHistory({ initialEntries: ["/comms"] });
    render(<App apiClient={harness.client} history={history} />);

    // Older escalation is still visible in Needs Input / Paused and counted in the nav badge (1 paused + 1 needs_owner_input = 2)
    const needsGroup = await screen.findByRole("region", {
      name: "Needs Input / Paused",
    });
    expect(
      within(needsGroup).getByText("Older Production Escalation"),
    ).toBeInTheDocument();

    const nav = screen.getByRole("navigation", {
      name: "Chat workspace sections",
    });
    const roomsLink = within(nav).getByRole("link", { name: /^Rooms/ });
    expect(
      await within(roomsLink).findByLabelText("2 rooms need attention"),
    ).toHaveTextContent("2");

    expect(harness.client.listCommsRooms).toHaveBeenCalledWith(
      { status: "needs_owner_input" },
      expect.any(AbortSignal),
    );
    expect(harness.client.listCommsRooms).toHaveBeenCalledWith(
      { status: "paused" },
      expect.any(AbortSignal),
    );
  });

  it("dismisses + New Room modal on Escape and keeps Show all visible when a focused section is empty", async () => {
    const user = userEvent.setup();
    const { client } = createCommsMockHarness();
    const history = createMemoryHistory({ initialEntries: ["/comms"] });

    render(<App apiClient={client} history={history} />);

    await screen.findByRole("region", { name: "Active" });

    // Open + New Room modal and dismiss via Escape
    await user.click(screen.getByRole("button", { name: "New Room" }));
    expect(
      screen.getByRole("dialog", { name: "New Agent Room" }),
    ).toBeInTheDocument();
    await user.keyboard("{Escape}");
    await waitFor(() => {
      expect(
        screen.queryByRole("dialog", { name: "New Agent Room" }),
      ).not.toBeInTheDocument();
    });

    // Focus Active rooms, then filter search so the focused section has 0 matches -> Show all button stays visible
    await user.click(
      screen.getByRole("button", { name: "Focus Active rooms" }),
    );
    const searchInput = screen.getByRole("searchbox", { name: "Search rooms" });
    await user.type(searchInput, "zzz-no-matching-room");
    expect(
      screen.getByText("No rooms match this filter."),
    ).toBeInTheDocument();
    const showAllBtn = screen.getByRole("button", { name: "Show all rooms" });
    expect(showAllBtn).toBeInTheDocument();

    await user.clear(searchInput);
    await user.click(showAllBtn);
    expect(
      screen.getByRole("region", { name: "Needs Input / Paused" }),
    ).toBeInTheDocument();
  });

  it("shows comms_room_opened jump chip on an empty personal /chat thread and deep-links View Decision Card to /inbox?card=<id> while refreshing on room_escalated", async () => {
    const user = userEvent.setup();
    const harness = createCommsMockHarness();

    // Empty messages array on personal /chat, only comms_room_opened event
    harness.setChatMessages([]);

    // Two pending decision cards in Inbox so deep-link selection of the second card is unambiguous
    const now = "2026-12-27T18:00:00Z";
    harness.setInboxCards([
      {
        id: "card_unrelated_1",
        org_id: "org_demo",
        product_id: "prod_alpha",
        product_name: "Alpha Platform",
        kind: "clarification_question",
        status: "pending",
        title: "First Unrelated Decision Card",
        recommendation: "Wait for QA.",
        why_you: "Owner preference.",
        evidence: [],
        options: ["Wait", "Proceed"],
        impact: "Low",
        after_your_answer: "Continues",
        is_unknown_outcome_hold: false,
        requested_by: "agent_worker",
        requested_by_name: "Systems Engineer",
        created_at: now,
      },
      {
        id: "card_escalated_target",
        org_id: "org_demo",
        product_id: "prod_alpha",
        product_name: "Alpha Platform",
        kind: "escalation_hold_resolution",
        status: "pending",
        title: "Target Escalation Card From Room",
        recommendation: "Approve production hotfix window.",
        why_you: "Escalated from Agent Comms room.",
        evidence: [],
        options: ["Approve", "Defer"],
        impact: "Unblocks release.",
        after_your_answer: "Room resumes.",
        is_unknown_outcome_hold: false,
        comms_room_id: "room_paused_limit",
        requested_by: "agent_lead",
        requested_by_name: "Lead Engineer",
        created_at: now,
      },
    ]);

    harness.setRoomDetail("room_paused_limit", {
      room: {
        id: "room_paused_limit",
        org_id: "org_demo",
        title: "Hotfix Escalation Room",
        topic: "Escalation handoff",
        kind: "cross_team",
        status: "needs_owner_input",
        pause_reason: "Awaiting owner sign-off",
        escalation_card_id: "card_escalated_target",
        created_by_owner: true,
        turn_count: 2,
        turn_limit: 20,
        participants: [
          {
            agent_id: "agent_lead",
            agent_name: "Lead Engineer",
            agent_role: "lead_engineer",
            team_id: "team_eng",
            team_name: "Core Engineering",
            is_team_lead: true,
            status: "active",
          },
        ],
        message_count: 0,
        active_turn_count: 0,
        created_at: now,
        updated_at: now,
      },
      participants: [
        {
          room_id: "room_paused_limit",
          agent_id: "agent_lead",
          agent_name: "Lead Engineer",
          agent_role: "lead_engineer",
          team_id: "team_eng",
          team_name: "Core Engineering",
          is_team_lead: true,
          status: "active",
          invited_by_owner: true,
          joined_at: now,
        },
      ],
      messages: [],
      turns: [],
      events: [],
    });

    // 1. Empty personal /chat session still renders the comms_room_opened jump chip instead of empty placeholder
    const history = createMemoryHistory({
      initialEntries: ["/chat?session=chat_1"],
    });
    render(<App apiClient={harness.client} history={history} />);

    const chip = await screen.findByRole("link", {
      name: /Opened Agent Comms room: Release Readiness Sync/i,
    });
    expect(chip).toBeInTheDocument();
    expect(
      screen.queryByText(/Start talking with Lead Engineer/i),
    ).not.toBeInTheDocument();

    // 2. Navigate to escalated room, verify room_escalated SSE invalidates inbox, and click "View Decision Card →"
    await user.click(chip);
    await user.click(await screen.findByText("Hotfix Escalation Room"));
    expect(
      await screen.findByRole("heading", { name: "Hotfix Escalation Room" }),
    ).toBeInTheDocument();

    vi.mocked(harness.client.getDashboard).mockClear();
    act(() => {
      harness.emitCommsEvent({
        org_id: "org_demo",
        room_id: "room_paused_limit",
        event_type: "room_escalated",
        payload_json: {
          room_id: "room_paused_limit",
          escalation_card_id: "card_escalated_target",
        },
        created_at: now,
      });
    });
    await waitFor(() => {
      expect(harness.client.getDashboard).toHaveBeenCalled();
    });

    const viewCardBtn = screen.getByRole("button", {
      name: /View Decision Card/i,
    });
    await user.click(viewCardBtn);

    // Lands on /inbox?card=card_escalated_target and selects the exact second card!
    await waitFor(() => {
      expect(history.location.pathname).toBe("/inbox");
      expect(history.location.search).toContain("card=card_escalated_target");
      expect(
        screen.getByRole("region", {
          name: "Decision Card: Target Escalation Card From Room",
        }),
      ).toBeInTheDocument();
    });
  });

  it("excludes multi-level descendants in Reports To and surfaces rejected Team Lead mutation errors in AgentsTeamsView", async () => {
    const user = userEvent.setup();
    const { client } = createCommsMockHarness();
    const history = createMemoryHistory({ initialEntries: ["/agents"] });

    render(<App apiClient={client} history={history} />);

    // Open Agent Settings for Chief Executive (agent_ceo -> agent_lead -> agent_worker)
    const ceoCard = await screen.findByRole("article", {
      name: "Agent Chief Executive",
    });
    await user.click(within(ceoCard).getByRole("button", { name: "Configure" }));
    const ceoDialog = await screen.findByRole("dialog", {
      name: "Agent Settings — Chief Executive",
    });
    const reportsSelect = within(ceoDialog).getByLabelText(
      "Reports To",
    ) as HTMLSelectElement;
    const values = Array.from(reportsSelect.options).map((o) => o.value);
    // Excludes self, direct reports (agent_lead, agent_qa_lead), AND grandchildren (agent_worker, agent_qa_auto)
    expect(values).not.toContain("agent_ceo");
    expect(values).not.toContain("agent_lead");
    expect(values).not.toContain("agent_worker");
    expect(values).not.toContain("agent_qa_lead");
    expect(values).not.toContain("agent_qa_auto");

    await user.click(within(ceoDialog).getByRole("button", { name: "Close" }));

    // Rejected Team Lead mutation surfaces API error banner
    vi.mocked(client.updateTeam).mockRejectedValueOnce(
      new ApiError(
        409,
        "conflict",
        "Team lead must be an active member of this team",
      ),
    );
    const engSection = screen.getByRole("region", {
      name: "Team Core Engineering",
    });
    const teamLeadSelect = within(engSection).getByLabelText(
      "Team Lead for Core Engineering",
    );
    await user.selectOptions(teamLeadSelect, "agent_worker");

    expect(
      await screen.findByRole("alert"),
    ).toHaveTextContent("Team lead must be an active member of this team");
  });

  it("renders the pause/attention banner below the transcript (above composer) and shows Limit Hit badges on turn-limit-paused rooms", async () => {
    const { client } = createCommsMockHarness();
    const history = createMemoryHistory({
      initialEntries: ["/comms?room=room_paused_limit"],
    });

    render(<App apiClient={client} history={history} />);

    // Left sidebar row shows distinct "Limit Hit" badge instead of generic "Paused"
    const needsGroup = await screen.findByRole("region", {
      name: "Needs Input / Paused",
    });
    expect(within(needsGroup).getByText("Limit Hit")).toBeInTheDocument();
    expect(within(needsGroup).queryByText("Paused")).not.toBeInTheDocument();

    // Room header shows "Limit Hit" pill next to "Turn 20 / 20"
    const roomPane = screen.getByRole("region", {
      name: "Agent communication room",
    });
    expect(
      await within(roomPane).findByRole("heading", {
        name: "Architecture Budget Review",
      }),
    ).toBeInTheDocument();
    expect(within(roomPane).getByText("Turn 20 / 20")).toBeInTheDocument();
    expect(within(roomPane).getByText("Limit Hit")).toBeInTheDocument();

    // The header comes first, then the transcript, and the banner right above the composer.
    expectInOrder(
      within(roomPane).getByText("Limit Hit"),
      within(roomPane).getByRole("log", { name: "Multi-agent transcript" }),
      within(roomPane).getByRole("status", { name: "Room attention banner" }),
      within(roomPane).getByRole("form", { name: "Chime in to room" }),
    );
  });

  it("uses the unified personal-chat composer box with slash commands (/pause, /continue, /help, skills) and strictly omits context management", async () => {
    const user = userEvent.setup();
    const { client } = createCommsMockHarness();
    vi.mocked(client.listChatSkills).mockResolvedValue({
      commands: [
        {
          name: "compact",
          description: "Compact conversation context window",
        },
      ],
      skills: [
        {
          name: "release-check",
          description: "Run release readiness checklist",
          source: "workspace",
        },
      ],
    });

    const history = createMemoryHistory({
      initialEntries: ["/comms?room=room_active_1"],
    });
    render(<App apiClient={client} history={history} />);

    expect(
      await screen.findByRole("heading", { name: "Release Readiness Sync" }),
    ).toBeInTheDocument();

    const roomPane = screen.getByRole("region", {
      name: "Agent communication room",
    });
    expect(
      within(
        within(roomPane).getByRole("form", { name: "Chime in to room" }),
      ).getByRole("textbox", { name: "Room message" }),
    ).toBeEnabled();
    // Strictly no context usage meter or Compact button
    expect(
      within(roomPane).queryByLabelText(/^Context window/),
    ).not.toBeInTheDocument();
    expect(
      within(roomPane).queryByRole("button", { name: /^Compact$/i }),
    ).not.toBeInTheDocument();

    // Open slash palette via "/" Commands button — includes room commands & discovered skills, omits /compact
    const slashBtn = within(roomPane).getByRole("button", {
      name: "Commands and skills",
    });
    await user.click(slashBtn);

    const palette = await screen.findByRole("listbox", {
      name: "Slash commands and skills",
    });
    expect(within(palette).getByText("/pause")).toBeInTheDocument();
    expect(within(palette).getByText("/continue")).toBeInTheDocument();
    expect(within(palette).getByText("/close")).toBeInTheDocument();
    expect(within(palette).getByText("/help")).toBeInTheDocument();
    expect(within(palette).getByText("/skills")).toBeInTheDocument();
    expect(within(palette).getByText("/release-check")).toBeInTheDocument();
    expect(within(palette).queryByText("/compact")).not.toBeInTheDocument();

    // Escape closes palette
    const textarea = screen.getByLabelText("Room message");
    await user.keyboard("{Escape}");
    expect(
      screen.queryByRole("listbox", { name: "Slash commands and skills" }),
    ).not.toBeInTheDocument();

    // Executing /pause on submit runs pauseCommsRoom directly and clears draft
    await user.type(textarea, "/pause");
    await user.keyboard("{Enter}");
    await waitFor(() => {
      expect(client.pauseCommsRoom).toHaveBeenCalledWith("room_active_1", {
        orgId: "org_demo",
      });
    });
    expect(textarea).toHaveValue("");
    expect(client.postCommsRoomMessage).not.toHaveBeenCalled();

    // Executing /continue on the now-paused room runs continueCommsRoom directly and clears draft
    await waitFor(() => {
      expect(screen.getByLabelText("Room attention banner")).toBeInTheDocument();
    });
    await user.type(textarea, "/continue");
    await user.keyboard("{Enter}");
    await waitFor(() => {
      expect(client.continueCommsRoom).toHaveBeenCalledWith("room_active_1", {
        orgId: "org_demo",
      });
    });
    expect(textarea).toHaveValue("");

    // Executing /help displays command hint notice cleanly
    await user.type(textarea, "/help");
    await user.keyboard("{Enter}");
    expect(
      await screen.findByText(/Room slash commands: \/pause/i),
    ).toBeInTheDocument();
    expect(textarea).toHaveValue("");
  });

  it("selects slash options on primary click only and links the palette to the textarea", async () => {
    const user = userEvent.setup();
    const { client } = createCommsMockHarness();
    render(
      <App
        apiClient={client}
        history={createMemoryHistory({
          initialEntries: ["/comms?room=room_active_1"],
        })}
      />,
    );
    const textarea = await screen.findByLabelText("Room message");
    expect(textarea).not.toHaveAttribute("aria-controls");
    expect(textarea).not.toHaveAttribute("aria-activedescendant");

    await user.type(textarea, "/");
    const palette = screen.getByRole("listbox", {
      name: "Slash commands and skills",
    });
    const option = (name: RegExp) =>
      within(palette).getByRole("option", { name });
    expect(textarea).toHaveAttribute("aria-controls", palette.id);
    const active = () =>
      document.getElementById(textarea.getAttribute("aria-activedescendant")!);
    expect(active()).toBe(option(/^\/pause/));
    await user.keyboard("{ArrowDown}");
    expect(active()).toBe(option(/^\/continue/));
    expect(active()).toHaveAttribute("aria-selected", "true");

    // Right and middle clicks never run a command.
    const close = option(/^\/close/);
    await user.pointer({ keys: "[MouseRight]", target: close });
    await user.pointer({ keys: "[MouseMiddle]", target: close });
    expect(client.closeCommsRoom).not.toHaveBeenCalled();
    expect(palette).toBeInTheDocument();

    // Every button keeps the draft focused, and selection waits for the click.
    expect(textarea).toHaveFocus();
    for (const button of [0, 1, 2]) {
      expect(fireEvent.mouseDown(close, { button })).toBe(false);
    }
    expect(closeConfirm()).toBeNull();
    act(() => close.click());
    expect(closeConfirm()).toBeVisible();
    expect(client.closeCommsRoom).not.toHaveBeenCalled();
  });

  it("closes a room with /close only once that is confirmed", async () => {
    const user = userEvent.setup();
    const { client } = createCommsMockHarness();
    render(
      <App
        apiClient={client}
        history={createMemoryHistory({
          initialEntries: ["/comms?room=room_active_1"],
        })}
      />,
    );
    const textarea = await screen.findByLabelText("Room message");

    // A second Enter and Escape both keep the room open, and lead back to the composer.
    for (const key of ["{Enter}", "{Escape}"]) {
      await user.type(textarea, "/close{Enter}");
      expect(closeConfirm()).toHaveAccessibleDescription(
        /takes no more messages/,
      );
      expect(textarea).toHaveValue("");
      expect(screen.getByRole("button", { name: "Keep Open" })).toHaveFocus();
      await user.keyboard(key);
      expect(closeConfirm()).toBeNull();
      expect(textarea).toHaveFocus();
    }

    // Sent with the button, and then abandoned for something else.
    const send = screen.getByRole("button", { name: "Send" });
    fireEvent.change(textarea, { target: { value: "/close " } });
    await user.click(send);
    expect(closeConfirm()).toBeVisible();
    await user.type(textarea, "One more thing");
    await user.click(send);
    await waitFor(() => expect(client.postCommsRoomMessage).toHaveBeenCalled());
    expect(closeConfirm()).toBeNull();

    // The question is about one room, so it does not follow the owner to another.
    await waitFor(() => expect(textarea).toBeEnabled());
    await user.type(textarea, "/close{Enter}");
    expect(closeConfirm()).toBeVisible();
    await user.click(screen.getByText("Architecture Budget Review"));
    await screen.findByRole("heading", { name: "Architecture Budget Review" });
    expect(closeConfirm()).toBeNull();
    expect(client.closeCommsRoom).not.toHaveBeenCalled();

    await user.type(screen.getByLabelText("Room message"), "/close{Enter}");
    await user.click(screen.getByRole("button", { name: "Close Permanently" }));
    expect(
      await screen.findByText("This room is closed. Transcript is read-only."),
    ).toBeInTheDocument();
    expect(client.closeCommsRoom).toHaveBeenCalledOnce();
    expect(client.closeCommsRoom).toHaveBeenCalledWith("room_paused_limit", {
      orgId: "org_demo",
    });
    expect(closeConfirm()).toBeNull();
  });

  describe("while it asks whether to close the room", () => {
    async function askToClose() {
      const user = userEvent.setup();
      const harness = createCommsMockHarness();
      const { client } = harness;
      render(
        <App
          apiClient={client}
          history={createMemoryHistory({
            initialEntries: ["/comms?room=room_active_1"],
          })}
        />,
      );
      const textarea = await screen.findByLabelText("Room message");
      await user.type(textarea, "/close{Enter}");
      expect(closeConfirm()).toBeVisible();
      const roomClosed = (room_id: string) =>
        act(() =>
          harness.emitCommsEvent({
            org_id: "org_demo",
            room_id,
            event_type: "room_closed",
            payload_json: { room_id },
            created_at: "2026-12-27T18:05:00Z",
          }),
        );
      return { user, client, textarea, roomClosed };
    }

    it("stops asking once the room was closed elsewhere, even if it cannot be loaded again", async () => {
      const { client, roomClosed } = await askToClose();
      vi.mocked(client.getCommsRoomDetail).mockClear();
      vi.mocked(client.getCommsRoomDetail).mockRejectedValue(
        apiError(503, "The store is offline."),
      );
      roomClosed("room_paused_limit");
      expect(closeConfirm()).toBeVisible();

      roomClosed("room_active_1");
      expect(closeConfirm()).toBeNull();
      await waitFor(() => expect(client.getCommsRoomDetail).toHaveBeenCalled());
      expect(
        await screen.findByText(/^Unable to refresh this room/),
      ).toBeVisible();
      expect(closeConfirm()).toBeNull();
      expect(client.closeCommsRoom).not.toHaveBeenCalled();
    });

    it("keeps the room open on Escape from the composer, after closing a palette there", async () => {
      const { user, client, textarea } = await askToClose();
      await user.click(textarea);
      for (const trigger of ["/", "@"]) {
        await user.keyboard(trigger);
        expect(screen.getByRole("listbox")).toBeVisible();
        await user.keyboard("{Escape}");
        expect(screen.queryByRole("listbox")).toBeNull();
        expect(closeConfirm()).toBeVisible();
        await user.keyboard("{Backspace}");
      }

      await user.keyboard("{Escape}");
      expect(closeConfirm()).toBeNull();
      expect(textarea).toHaveFocus();
      expect(client.closeCommsRoom).not.toHaveBeenCalled();
    });

    it("leaves Escape to a dialog on top of it", async () => {
      const { user } = await askToClose();
      await user.click(screen.getByRole("button", { name: "Invite Agent" }));
      const dialog = screen.getByRole("dialog", { name: "Invite Agent to Room" });
      await user.keyboard("{Escape}");
      expect(dialog).not.toBeInTheDocument();
      expect(closeConfirm()).toBeVisible();

      await user.keyboard("{Escape}");
      expect(closeConfirm()).toBeNull();
    });

    it("moves the focus back to Keep Open when it is asked again", async () => {
      const { user, textarea } = await askToClose();
      const keepOpen = screen.getByRole("button", { name: "Keep Open" });
      for (const _again of [1, 2]) {
        expect(keepOpen).toHaveFocus();
        await user.click(textarea);
        expect(textarea).toHaveFocus();
        await user.keyboard("/close{Enter}");
        expect(closeConfirm()).toBeVisible();
      }
      expect(keepOpen).toHaveFocus();
    });

    it.each(["Close Permanently", "Close Room"])(
      "closes it with %s, without a detour to the composer",
      async (button) => {
        const { user, client, textarea } = await askToClose();
        const close = vi.mocked(client.closeCommsRoom).getMockImplementation()!;
        const answer = createDeferred<void>();
        vi.mocked(client.closeCommsRoom).mockImplementation(async (...args) => {
          await answer.promise;
          return close(...args);
        });
        const focused = vi.spyOn(textarea, "focus");
        await user.click(screen.getByRole("button", { name: button }));
        expect(closeConfirm()).toBeNull();
        expect(client.closeCommsRoom).toHaveBeenCalledExactlyOnceWith(
          "room_active_1",
          { orgId: "org_demo" },
        );

        await act(async () => answer.resolve());
        expect(
          await screen.findByText(
            "This room is closed. Transcript is read-only.",
          ),
        ).toBeVisible();
        expect(focused).not.toHaveBeenCalled();
      },
    );
  });

  describe("slash completion inside a longer draft", () => {
    async function openRoom() {
      const user = userEvent.setup();
      const { client } = createCommsMockHarness();
      vi.mocked(client.listChatSkills).mockResolvedValue({
        commands: [],
        skills: [
          { name: "clean-build", description: "Rebuild", source: "workspace" },
        ],
      });
      render(
        <App
          apiClient={client}
          history={createMemoryHistory({
            initialEntries: ["/comms?room=room_active_1"],
          })}
        />,
      );
      const input = await screen.findByLabelText<HTMLTextAreaElement>(
        "Room message",
      );
      // Wait for the skill catalog, so that a closed palette means something.
      fireEvent.change(input, { target: { value: "/" } });
      await screen.findByText("/clean-build");
      fireEvent.change(input, { target: { value: "" } });
      /** `|` marks the caret. */
      async function setDraft(marked: string) {
        const offset = marked.indexOf("|");
        fireEvent.change(input, { target: { value: marked.replace("|", "") } });
        await user.pointer({ keys: "[MouseLeft]", target: input, offset });
        expect(input.selectionStart).toBe(offset);
      }
      return { user, input, client, setDraft };
    }
    const palette = () =>
      screen.queryByRole("listbox", { name: "Slash commands and skills" });
    const options = () => paletteNames(palette()!);

    it("never runs a room command from inside a path", async () => {
      const { user, input, client, setDraft } = await openRoom();
      const draft = "Inspect /client after deployment";
      await setDraft("Inspect /cl|ient after deployment");
      expect(palette()).toBeNull();

      await user.keyboard("{Tab}");
      expect(input).toHaveValue(draft);
      expect(client.closeCommsRoom).not.toHaveBeenCalled();

      // Enter sends the message exactly as written.
      await setDraft("Inspect /cl|ient after deployment");
      await user.keyboard("{Enter}");
      await waitFor(() =>
        expect(client.postCommsRoomMessage).toHaveBeenCalledWith(
          "room_active_1",
          { content: draft, mentioned_agent_ids: [] },
          { orgId: "org_demo" },
        ),
      );
      expect(client.closeCommsRoom).not.toHaveBeenCalled();
    });

    it.each(["Tab", "Enter"])(
      "offers and inserts only skills beside prose with %s",
      async (key) => {
        const { user, input, client, setDraft } = await openRoom();
        for (const [marked, completed] of [
          ["Inspect /cl| after", "Inspect /clean-build after"],
          ["Inspect /cl|", "Inspect /clean-build "],
          ["/cl| after", "/clean-build after"],
        ] as const) {
          await setDraft(marked);
          expect(options()).toEqual(["/clean-build"]);
          await user.keyboard(`{${key}}`);
          expect(input).toHaveValue(completed);
        }
        await setDraft("Then /close|");
        expect(palette()).toBeNull();
        expect(client.closeCommsRoom).not.toHaveBeenCalled();
        expect(client.postCommsRoomMessage).not.toHaveBeenCalled();
      },
    );

    it("replaces the whole token when Commands is opened inside one", async () => {
      const { user, input, setDraft } = await openRoom();
      const button = screen.getByRole("button", { name: "Commands and skills" });
      for (const [marked, completed] of [
        ["/cle|an", "/clean-build "],
        ["Then /cle|an after", "Then /clean-build after"],
        // A path is not a token to replace.
        ["See /cle|an/up", "See /clean/up /clean-build "],
      ] as const) {
        await setDraft(marked);
        expect(palette()).toBeNull();
        await user.click(button);
        await user.click(
          within(palette()!).getByRole("option", { name: /^\/clean-build/ }),
        );
        expect(input).toHaveValue(completed);
      }
    });

    it("omits room commands from the Commands button while there is prose", async () => {
      const { user, input, client, setDraft } = await openRoom();
      const button = screen.getByRole("button", { name: "Commands and skills" });
      await setDraft("Ready to ship|");
      await user.click(button);
      expect(options()).toEqual(["/clean-build"]);
      await user.keyboard("{Escape}");

      await setDraft("/clo|");
      expect(options()).toContain("/close");
      await user.keyboard("{Tab}");
      expect(closeConfirm()).toBeVisible();
      expect(client.closeCommsRoom).not.toHaveBeenCalled();
      expect(input).toHaveValue("");
    });
  });

  it("limits messages in UTF-8 bytes, as the server does", async () => {
    const user = userEvent.setup();
    const { client } = createCommsMockHarness();
    render(
      <App
        apiClient={client}
        history={createMemoryHistory({
          initialEntries: ["/comms?room=room_active_1"],
        })}
      />,
    );
    const textarea = await screen.findByLabelText("Room message");
    const send = screen.getByRole("button", { name: "Send" });
    // Each has far fewer characters than the limit of 8,192 bytes, but more bytes.
    for (const [text, count] of [
      ["界".repeat(2731), "8,193 / 8,192 bytes"],
      ["🚀".repeat(2049), "8,196 / 8,192 bytes"],
    ] as const) {
      fireEvent.change(textarea, { target: { value: text } });
      expect(screen.getByRole("alert")).toHaveTextContent(
        "This message exceeds the 8,192-byte limit.",
      );
      expect(screen.getByText(count)).toBeVisible();
      expect(textarea).toBeInvalid();
      expect(textarea).toHaveAccessibleDescription(new RegExp(`${count}$`));
      expect(send).toBeDisabled();
      await user.type(textarea, "{Enter}");
      expect(textarea).toHaveValue(text);
    }
    expect(client.postCommsRoomMessage).not.toHaveBeenCalled();

    // Exactly as long as the server allows.
    const fitting = `${"界".repeat(2730)}ok`;
    fireEvent.change(textarea, { target: { value: `${fitting}\u0085` } });
    expect(screen.queryByRole("alert")).toBeNull();
    expect(textarea).toBeValid();
    expect(screen.getByText("8,192 / 8,192 bytes")).toBeVisible();
    await user.click(send);
    await waitFor(() =>
      expect(client.postCommsRoomMessage).toHaveBeenCalledWith(
        "room_active_1",
        { content: fitting, mentioned_agent_ids: [] },
        { orgId: "org_demo" },
      ),
    );

    // An opening message is a message like any other.
    await user.click(screen.getByRole("button", { name: "New Room" }));
    const dialog = screen.getByRole("dialog", { name: "New Agent Room" });
    const opening = within(dialog).getByLabelText("Opening Message (optional)");
    const create = within(dialog).getByRole("button", { name: "Create Room" });
    fireEvent.change(opening, { target: { value: "🚀".repeat(2049) } });
    expect(within(dialog).getByRole("alert")).toHaveTextContent(
      "This message exceeds the 8,192-byte limit.",
    );
    expect(create).toBeDisabled();
    expect(opening).toBeInvalid();
    expect(opening).toHaveAccessibleDescription(/8,196 \/ 8,192 bytes$/);
    fireEvent.change(opening, { target: { value: "🚀".repeat(2048) } });
    expect(within(dialog).queryByRole("alert")).toBeNull();
    expect(create).toBeEnabled();
    expect(opening).toBeValid();
    expect(opening).toHaveAccessibleDescription("8,192 / 8,192 bytes");
    fireEvent.change(opening, { target: { value: "Hello" } });
    expect(opening).not.toHaveAttribute("aria-describedby");
  });

  it("tells same-named agents apart in New Room and rejects a deselected one", async () => {
    const user = userEvent.setup();
    const { client } = createCommsMockHarness();
    const roster = await client.listAgentsAndTeams();
    vi.mocked(client.listAgentsAndTeams).mockResolvedValue({
      ...roster,
      agents: roster.agents.map((a) =>
        a.id === "agent_ceo" ? { ...a, name: "QA Lead" } : a,
      ),
    });
    render(
      <App
        apiClient={client}
        history={createMemoryHistory({ initialEntries: ["/comms"] })}
      />,
    );
    const newRoom = await screen.findByRole("button", { name: "New Room" });
    await waitFor(() => expect(newRoom).toBeEnabled());
    await user.click(newRoom);
    const dialog = screen.getByRole("dialog", { name: "New Agent Room" });
    const picker = within(dialog).getByRole("group", {
      name: "Select room participants",
    });
    const ceo = within(picker).getByRole("checkbox", { name: /agent_ceo/ });
    const qa = within(picker).getByRole("checkbox", { name: /agent_qa_lead/ });
    // Unique names stay free of IDs.
    expect(within(picker).getAllByRole("checkbox").length).toBeGreaterThan(2);
    expect(
      new Set(within(picker).getAllByRole("checkbox", { name: /agent_/ })),
    ).toEqual(new Set([ceo, qa]));

    await user.click(ceo);
    await user.click(qa);
    fireEvent.change(within(dialog).getByLabelText("Room Title"), {
      target: { value: "Sync" },
    });
    fireEvent.change(
      within(dialog).getByLabelText("Opening Message (optional)"),
      { target: { value: "@QA Lead (agent_ceo) kick us off" } },
    );
    const create = within(dialog).getByRole<HTMLButtonElement>("button", {
      name: "Create Room",
    });
    expect(create).toBeEnabled();

    await user.click(ceo);
    expect(within(dialog).getByRole("alert")).toHaveTextContent(
      "@QA Lead (agent_ceo) is not one of this room’s active participants",
    );
    expect(create).toBeDisabled();
    fireEvent.submit(create.form!);
    expect(client.createCommsRoom).not.toHaveBeenCalled();

    await user.click(ceo);
    expect(within(dialog).queryByRole("alert")).not.toBeInTheDocument();
    await user.click(create);
    await waitFor(() =>
      expect(client.createCommsRoom).toHaveBeenCalledWith(
        expect.objectContaining({ mentioned_agent_ids: ["agent_ceo"] }),
      ),
    );
  });

  it("counts the mentions of an opening message as it is sent", async () => {
    const user = userEvent.setup();
    const { client } = createCommsMockHarness();
    render(
      <App
        apiClient={client}
        history={createMemoryHistory({ initialEntries: ["/comms"] })}
      />,
    );
    const newRoom = await screen.findByRole("button", { name: "New Room" });
    await waitFor(() => expect(newRoom).toBeEnabled());
    await user.click(newRoom);
    const dialog = screen.getByRole("dialog", { name: "New Agent Room" });
    const names = [
      "Chief Executive",
      "Lead Engineer",
      "Systems Engineer",
      "QA Lead",
    ];
    for (const name of names) {
      await user.click(
        within(dialog).getByRole("checkbox", { name: new RegExp(name) }),
      );
    }
    fireEvent.change(within(dialog).getByLabelText("Room Title"), {
      target: { value: "Sync" },
    });
    const opening = within(dialog).getByLabelText("Opening Message (optional)");
    const create = within(dialog).getByRole<HTMLButtonElement>("button", {
      name: "Create Room",
    });
    // U+0085 is trimmed off, which leaves the first name at the start of the message.
    const mention = (count: number) =>
      `\u0085${names.slice(0, count).map((name) => `@${name}`).join(" ")}`;
    fireEvent.change(opening, { target: { value: mention(4) } });
    expect(within(dialog).getByRole("alert")).toHaveTextContent(
      "Mention at most 3 agents per message",
    );
    expect(create).toBeDisabled();
    fireEvent.submit(create.form!);
    expect(client.createCommsRoom).not.toHaveBeenCalled();

    fireEvent.change(opening, { target: { value: mention(3) } });
    expect(within(dialog).queryByRole("alert")).toBeNull();
    await user.click(create);
    await waitFor(() =>
      expect(client.createCommsRoom).toHaveBeenCalledWith(
        expect.objectContaining({
          initial_message: mention(3).slice(1),
          mentioned_agent_ids: ["agent_ceo", "agent_lead", "agent_worker"],
        }),
      ),
    );
  });

  it("tells same-named agents apart in Invite Agent", async () => {
    const user = userEvent.setup();
    const { client } = createCommsMockHarness();
    const roster = await client.listAgentsAndTeams();
    vi.mocked(client.listAgentsAndTeams).mockResolvedValue({
      ...roster,
      agents: roster.agents.map((a) =>
        a.id === "agent_qa_lead" ? { ...a, name: "Chief Executive" } : a,
      ),
    });
    render(
      <App
        apiClient={client}
        history={createMemoryHistory({
          initialEntries: ["/comms?room=room_closed_1"],
        })}
      />,
    );
    await user.click(await screen.findByText("Architecture Budget Review"));
    const invite = await screen.findByRole("button", { name: "Invite Agent" });
    await waitFor(() => expect(invite).toBeEnabled());
    await user.click(invite);
    const labels = within(screen.getByLabelText("Active Agent"))
      .getAllByRole("option")
      .map((o) => o.textContent!);
    expect(labels.filter((l) => l.startsWith("Chief Executive"))).toEqual([
      expect.stringMatching(/ · agent_(ceo|qa_lead)$/),
      expect.stringMatching(/ · agent_(ceo|qa_lead)$/),
    ]);
    // Unique names stay free of IDs.
    for (const label of labels.filter((l) => !l.startsWith("Chief"))) {
      expect(label).not.toContain("agent_");
    }
  });

  describe("inline @mention autocomplete", () => {
    async function openRoom(
      harness = createCommsMockHarness(),
      roomId = "room_active_1",
    ) {
      const user = userEvent.setup();
      render(
        <App
          apiClient={harness.client}
          history={createMemoryHistory({
            initialEntries: [`/comms?room=${roomId}`],
          })}
        />,
      );
      const input = await screen.findByLabelText<HTMLTextAreaElement>(
        "Room message",
      );
      return { user, input, client: harness.client };
    }
    /** The default room, with one agent renamed to the single word "Lead". */
    function roomWithLead() {
      const harness = createCommsMockHarness();
      const detail = harness.getRoomDetail("room_active_1")!;
      harness.setRoomDetail("room_active_1", {
        ...detail,
        participants: detail.participants.map((p) =>
          p.agent_id === "agent_ceo" ? { ...p, agent_name: "Lead" } : p,
        ),
      });
      return harness;
    }
    const popover = () =>
      screen.queryByRole("listbox", { name: "Mention an agent" });
    const optionNames = () => paletteNames(popover()!);
    const activeOption = (input: HTMLElement) =>
      document.getElementById(input.getAttribute("aria-activedescendant")!);

    it("opens on @, filters by name, role and ID, and inserts with the keyboard", async () => {
      const { user, input, client } = await openRoom();
      expect(input).toHaveAttribute(
        "placeholder",
        "Message the room — type @ to mention an agent, or / for commands",
      );
      await user.type(input, "Hi @");
      expect(optionNames()).toEqual([
        "@Lead Engineer",
        "@QA Lead",
        "@Chief Executive",
      ]);
      expect(input).toHaveAttribute("aria-controls", popover()!.id);
      expect(activeOption(input)).toHaveTextContent("@Lead Engineer");

      await user.keyboard("lead eng");
      expect(optionNames()).toEqual(["@Lead Engineer"]);
      await user.clear(input);
      await user.type(input, "@ceo");
      expect(optionNames()).toEqual(["@Chief Executive"]);
      await user.clear(input);
      await user.type(input, "@agent_qa");
      expect(optionNames()).toEqual(["@QA Lead"]);

      await user.clear(input);
      await user.type(input, "@lead");
      expect(optionNames()).toEqual(["@Lead Engineer", "@QA Lead"]);
      await user.keyboard("{ArrowDown}");
      expect(activeOption(input)).toHaveTextContent("@QA Lead");
      await user.keyboard("{ArrowUp}{ArrowUp}{Enter}");
      expect(input).toHaveValue("@QA Lead ");
      expect(input.selectionStart).toBe("@QA Lead ".length);
      expect(popover()).toBeNull();
      expect(input).not.toHaveAttribute("aria-controls");
      expect(client.postCommsRoomMessage).not.toHaveBeenCalled();

      await user.keyboard("please check{Enter}");
      await waitFor(() =>
        expect(client.postCommsRoomMessage).toHaveBeenCalledWith(
          "room_active_1",
          {
            content: "@QA Lead please check",
            mentioned_agent_ids: ["agent_qa_lead"],
          },
          { orgId: "org_demo" },
        ),
      );
    });

    it("completes at the caret with Tab and leaves the rest of the draft alone", async () => {
      const { user, input } = await openRoom();
      await user.type(input, "Ask  about the release");
      await user.type(input, "@chi", {
        initialSelectionStart: 4,
        initialSelectionEnd: 4,
      });
      await user.keyboard("{Tab}");
      expect(input).toHaveValue("Ask @Chief Executive about the release");
      expect(input).toHaveFocus();
      expect(input.selectionStart).toBe("Ask @Chief Executive ".length);
      await user.keyboard("now ");
      expect(input).toHaveValue("Ask @Chief Executive now about the release");
    });

    it("closes on Escape for that query only, and stays shut for prose and emails", async () => {
      const { user, input } = await openRoom();
      await user.type(input, "@le");
      await user.keyboard("{Escape}");
      expect(popover()).toBeNull();
      expect(input).toHaveValue("@le");
      await user.keyboard("a");
      expect(popover()).not.toBeNull();

      await user.clear(input);
      await user.type(input, "foo@");
      expect(popover()).toBeNull();
      await user.clear(input);
      await user.type(input, "@Lead Engineer demo");
      expect(popover()).toBeNull();
    });

    it("closes once punctuation follows a finished mention", async () => {
      const { input } = await openRoom(roomWithLead());
      for (const draft of ["@Lead,", "Ping @Lead?", "(@Lead)", "@Lead's"]) {
        fireEvent.change(input, { target: { value: draft } });
        expect(popover()).toBeNull();
      }
      // Still being typed, or nobody's name at all.
      fireEvent.change(input, { target: { value: "@Lead" } });
      expect(optionNames()).toContain("@Lead");
      fireEvent.change(input, { target: { value: "@Nobody," } });
      expect(popover()).toHaveTextContent("No agents in this room match");
    });

    it("forgets a closed query once its draft is sent", async () => {
      const { user, input, client } = await openRoom();
      await user.type(input, "@le");
      await user.keyboard("{Escape}{Enter}");
      await waitFor(() => expect(input).toHaveValue(""));
      expect(client.postCommsRoomMessage).toHaveBeenCalledWith(
        "room_active_1",
        { content: "@le", mentioned_agent_ids: [] },
        { orgId: "org_demo" },
      );

      fireEvent.change(input, { target: { value: "@le" } });
      expect(popover()).not.toBeNull();
    });

    it("closes on a press outside the composer until the query changes", async () => {
      const { user, input } = await openRoom();
      await user.type(input, "@l");
      fireEvent.pointerDown(input);
      expect(popover()).not.toBeNull();
      fireEvent.pointerDown(document.body);
      expect(popover()).toBeNull();
      await user.type(input, "e");
      expect(popover()).not.toBeNull();
    });

    it("submits typed mentions without using the popover", async () => {
      const { input, client } = await openRoom();
      fireEvent.change(input, {
        target: { value: "@Lead Engineer demo handoff" },
      });
      fireEvent.keyDown(input, { key: "Enter" });
      await waitFor(() =>
        expect(client.postCommsRoomMessage).toHaveBeenCalledWith(
          "room_active_1",
          {
            content: "@Lead Engineer demo handoff",
            mentioned_agent_ids: ["agent_lead"],
          },
          { orgId: "org_demo" },
        ),
      );
    });

    it("blocks a fourth agent but lets a mentioned one be repeated", async () => {
      const { user, input } = await openRoom(
        addFourthParticipant(createCommsMockHarness()),
      );
      const draft = "@Lead Engineer, @Chief Executive and @QA Lead, @";
      await user.type(input, draft);
      expect(
        within(popover()!).getByText("Max 3 mentions per message"),
      ).toBeVisible();
      const fourth = within(popover()!).getByRole("option", {
        name: /@QA Specialist/,
      });
      expect(fourth).toHaveAttribute("aria-disabled", "true");
      await user.click(fourth);
      expect(input).toHaveValue(draft);

      // Arrow keys skip the unavailable agent.
      await user.keyboard("{ArrowDown}{ArrowDown}{ArrowDown}{ArrowDown}");
      expect(activeOption(input)).toHaveTextContent("@QA Lead");
      await user.keyboard("{Enter}");
      expect(input).toHaveValue(`${draft}QA Lead `);
      expect(screen.getByRole("button", { name: "Send" })).toBeEnabled();
    });

    it("keeps focus on any mouse press and selects on primary click only", async () => {
      const { user, input } = await openRoom();
      await user.type(input, "@");
      const qa = within(popover()!).getByRole("option", { name: /@QA Lead/ });
      await user.pointer({ keys: "[MouseRight]", target: qa });
      await user.pointer({ keys: "[MouseMiddle]", target: qa });
      expect(input).toHaveFocus();
      expect(input).toHaveValue("@");
      await user.keyboard("{Escape}");
      expect(popover()).toBeNull();

      await user.clear(input);
      await user.type(input, "@");
      await user.click(
        within(popover()!).getByRole("option", { name: /@QA Lead/ }),
      );
      expect(input).toHaveValue("@QA Lead ");
      expect(input).toHaveFocus();
    });

    it("shows one palette at a time, following the trigger at the caret", async () => {
      const harness = createCommsMockHarness();
      vi.mocked(harness.client.listChatSkills).mockResolvedValue({
        commands: [],
        skills: [
          { name: "patch-notes", description: "Draft notes", source: "workspace" },
        ],
      });
      const { user, input } = await openRoom(harness);
      const slash = () =>
        screen.queryByRole("listbox", { name: "Slash commands and skills" });
      await user.type(input, "/pa @le");
      expect(slash()).toBeNull();
      expect(popover()).not.toBeNull();

      input.setSelectionRange(3, 3);
      fireEvent.select(input);
      expect(popover()).toBeNull();
      expect(slash()).not.toBeNull();
      expect(input).toHaveAttribute("aria-controls", slash()!.id);

      input.setSelectionRange(7, 7);
      fireEvent.select(input);
      expect(popover()).not.toBeNull();
      await user.click(
        screen.getByRole("button", { name: "Commands and skills" }),
      );
      expect(popover()).toBeNull();
      expect(slash()).not.toBeNull();
    });

    it("targets one of two participants who share a name", async () => {
      const harness = createCommsMockHarness();
      const detail = harness.getRoomDetail("room_active_1")!;
      harness.setRoomDetail("room_active_1", {
        ...detail,
        participants: detail.participants.map((p) =>
          p.agent_id === "agent_ceo" ? { ...p, agent_name: "QA Lead" } : p,
        ),
      });
      const { user, input } = await openRoom(harness);
      await user.type(input, "@QA Lead status?");
      expect(
        screen.getByText(/More than one agent is named QA Lead/),
      ).toBeVisible();
      expect(screen.getByRole("button", { name: "Send" })).toBeDisabled();

      await user.clear(input);
      await user.type(input, "@qa");
      expect(optionNames()).toEqual([
        "@QA Lead (agent_qa_lead)",
        "@QA Lead (agent_ceo)",
      ]);
      await user.keyboard("{ArrowDown}{Enter}status?{Enter}");
      await waitFor(() =>
        expect(harness.client.postCommsRoomMessage).toHaveBeenCalledWith(
          "room_active_1",
          {
            content: "@QA Lead (agent_ceo) status?",
            mentioned_agent_ids: ["agent_ceo"],
          },
          { orgId: "org_demo" },
        ),
      );
    });

    it("blocks a qualified mention once that participant is removed", async () => {
      const harness = createCommsMockHarness();
      const detail = harness.getRoomDetail("room_active_1")!;
      const withCeo = (status: CommsParticipantItem["status"]) => ({
        ...detail,
        participants: detail.participants.map((p) =>
          p.agent_id === "agent_ceo"
            ? { ...p, agent_name: "QA Lead", status }
            : p,
        ),
      });
      harness.setRoomDetail("room_active_1", withCeo("active"));
      const { input, client } = await openRoom(harness);
      fireEvent.change(input, {
        target: { value: "@QA Lead (agent_ceo) status?" },
      });
      const send = screen.getByRole("button", { name: "Send" });
      expect(send).toBeEnabled();

      harness.setRoomDetail("room_active_1", withCeo("disabled"));
      act(() => {
        harness.emitCommsEvent({
          org_id: "org_demo",
          room_id: "room_active_1",
          event_type: "room_snapshot",
          payload_json: {
            room: { ...detail.room, updated_at: "2026-12-27T18:10:00Z" },
          },
          created_at: "2026-12-27T18:10:00Z",
        });
      });
      expect(
        await screen.findByText(/@QA Lead \(agent_ceo\) is not one of this room’s active/),
      ).toBeVisible();
      expect(send).toBeDisabled();
      fireEvent.keyDown(input, { key: "Enter" });
      expect(client.postCommsRoomMessage).not.toHaveBeenCalled();

      fireEvent.change(input, { target: { value: "@QA Lead status?" } });
      expect(send).toBeEnabled();
    });

    it("blocks a former name but not prose that ends in an ID", async () => {
      const harness = createCommsMockHarness();
      const detail = harness.getRoomDetail("room_active_1")!;
      const names: Record<string, string> = {
        agent_ceo: "Lead",
        agent_qa_lead: "Principal Engineer",
      };
      harness.setRoomDetail("room_active_1", {
        ...detail,
        participants: detail.participants
          .filter((p) => p.agent_id in names)
          .map((p) => ({ ...p, agent_name: names[p.agent_id]! })),
      });
      const { user, input, client } = await openRoom(harness);
      const send = screen.getByRole("button", { name: "Send" });
      fireEvent.change(input, {
        target: { value: "@Lead Engineer (agent_qa_lead) status?" },
      });
      expect(
        screen.getByText(/Use @Principal Engineer \(agent_qa_lead\)/),
      ).toBeVisible();
      expect(send).toBeDisabled();
      fireEvent.keyDown(input, { key: "Enter" });
      expect(client.postCommsRoomMessage).not.toHaveBeenCalled();

      const content = "@everyone please ask Bob (agent_x)";
      fireEvent.change(input, { target: { value: content } });
      expect(send).toBeEnabled();
      await user.click(send);
      await waitFor(() =>
        expect(client.postCommsRoomMessage).toHaveBeenCalledWith(
          "room_active_1",
          { content, mentioned_agent_ids: [] },
          { orgId: "org_demo" },
        ),
      );
    });

    it("qualifies a name that would merge with the text after it", async () => {
      const { user, input, client } = await openRoom(roomWithLead());
      await user.type(input, "Engineer about this");
      await user.type(input, "@", {
        initialSelectionStart: 0,
        initialSelectionEnd: 0,
      });
      await user.click(
        within(popover()!).getByRole("option", { name: /^@Lead \(agent_ceo\)/ }),
      );
      const content = "@Lead (agent_ceo) Engineer about this";
      expect(input).toHaveValue(content);
      expect(input.selectionStart).toBe("@Lead (agent_ceo) ".length);
      expect(popover()).toBeNull();
      await user.keyboard("{Enter}");
      await waitFor(() =>
        expect(client.postCommsRoomMessage).toHaveBeenCalledWith(
          "room_active_1",
          { content, mentioned_agent_ids: ["agent_ceo"] },
          { orgId: "org_demo" },
        ),
      );
    });
  });

  it("invalidates open room detail on SSE room_snapshot lag recovery so missed messages are fetched", async () => {
    const harness = createCommsMockHarness();
    const history = createMemoryHistory({
      initialEntries: ["/comms?room=room_active_1"],
    });
    render(<App apiClient={harness.client} history={history} />);

    expect(
      await screen.findByRole("heading", { name: "Release Readiness Sync" }),
    ).toBeInTheDocument();

    const base = harness.getRoomDetail("room_active_1")!;
    const recoveredMsg: CommsMessageItem = {
      id: "rmsg_recovered_lag",
      room_id: "room_active_1",
      seq: 3,
      sender_kind: "agent",
      sender_agent_id: "agent_ceo",
      sender_name: "Chief Executive",
      content: "Recovered message after SSE broadcast lag.",
      mentioned_agent_ids: [],
      created_at: "2026-12-27T18:10:00Z",
    };
    const updatedSummary: CommsRoomSummary = {
      ...base.room,
      turn_count: base.room.turn_count + 1,
      message_count: base.room.message_count + 1,
      active_turn_count: 0,
      updated_at: "2026-12-27T18:10:00Z",
    };
    harness.setRoomDetail("room_active_1", {
      ...base,
      room: updatedSummary,
      messages: [...base.messages, recoveredMsg],
    });

    vi.mocked(harness.client.getCommsRoomDetail).mockClear();

    // Emit SSE room_snapshot (as emitted after RecvError::Lagged) for the currently open room
    act(() => {
      harness.emitCommsEvent({
        org_id: "org_demo",
        room_id: "room_active_1",
        event_type: "room_snapshot",
        payload_json: {
          room: updatedSummary,
        },
        created_at: "2026-12-27T18:10:00Z",
      });
    });

    await waitFor(() => {
      expect(harness.client.getCommsRoomDetail).toHaveBeenCalledWith(
        "room_active_1",
        "org_demo",
        expect.any(AbortSignal),
      );
    });
    expect(
      await screen.findByText("Recovered message after SSE broadcast lag."),
    ).toBeInTheDocument();
  });

  it("refetches a cached room on opening it after its snapshot arrived elsewhere", async () => {
    const user = userEvent.setup();
    const harness = createCommsMockHarness();
    render(
      <App
        apiClient={harness.client}
        history={createMemoryHistory({
          initialEntries: ["/comms?room=room_active_1"],
        })}
      />,
    );
    const openRoom = async (title: string) => {
      await user.click(
        within(
          await screen.findByRole("complementary", { name: /rooms/i }),
        ).getByText(title),
      );
      await screen.findByRole("heading", { name: title });
    };
    await screen.findByRole("heading", { name: "Release Readiness Sync" });
    const base = harness.getRoomDetail("room_active_1")!;
    const emitSnapshot = () =>
      act(() =>
        harness.emitCommsEvent({
          org_id: "org_demo",
          room_id: "room_active_1",
          event_type: "room_snapshot",
          payload_json: { room: base.room },
          created_at: base.room.updated_at,
        }),
      );
    // The stream's first snapshot arrives while the room is open, the next one after
    // switching away. Neither differs from the cached room.
    emitSnapshot();
    await openRoom("Architecture Budget Review");
    harness.setRoomDetail("room_active_1", {
      ...base,
      messages: [
        ...base.messages,
        {
          ...base.messages[0]!,
          id: "rmsg_missed",
          seq: 99,
          content: "Missed while another room was open.",
        },
      ],
    });
    vi.mocked(harness.client.getCommsRoomDetail).mockClear();
    emitSnapshot();
    // Only marked stale until it is opened.
    expect(harness.client.getCommsRoomDetail).not.toHaveBeenCalled();

    await openRoom("Release Readiness Sync");
    expect(
      await screen.findByText("Missed while another room was open."),
    ).toBeInTheDocument();
  });

  it("shows an infrastructure plan's environment and digest beside Accept", async () => {
    const harness = createCommsMockHarness();
    const [base] = (await harness.client.listInbox()).cards;
    const digest = "ab".repeat(32);
    const plan: InboxCardItem = {
      ...base!,
      id: "card_infra",
      kind: "infra_exact_plan_approval",
      title: "Apply network plan",
      target_environment: { name: "prod-primary", tier: "production" },
      plan_sha256: digest,
    };
    harness.setInboxCards([
      plan,
      {
        ...plan,
        id: "card_action",
        kind: "plan_action_approval",
        title: "Restart workers",
      },
    ]);
    const user = userEvent.setup();
    render(
      <App
        apiClient={harness.client}
        history={createMemoryHistory({ initialEntries: ["/inbox"] })}
      />,
    );
    const card = await screen.findByRole("region", {
      name: "Decision Card: Apply network plan",
    });
    const target = within(card).getByLabelText("Plan being approved");
    expect(target).toHaveTextContent("prod-primary (production)");
    expect(target).toHaveTextContent(digest);
    // In view without opening the details, and before the button that approves it.
    expect(target).toBeVisible();
    expectInOrder(target, within(card).getByRole("button", { name: "Accept" }));

    // Other cards keep both in the collapsed section, which says so.
    await user.click(screen.getByRole("option", { name: /Restart workers/ }));
    const other = screen.getByRole("region", {
      name: "Decision Card: Restart workers",
    });
    expect(within(other).queryByLabelText("Plan being approved")).toBeNull();
    expect(
      within(other).getByText(/environment, plan digest/),
    ).toBeVisible();
    expect(within(other).getByText(digest)).not.toBeVisible();
  });

  it("never preselects a Decision Card alternative and opens the source room from the card header", async () => {
    const user = userEvent.setup();
    const { client } = createCommsMockHarness();
    const history = createMemoryHistory({ initialEntries: ["/inbox"] });

    render(<App apiClient={client} history={history} />);

    const card = await screen.findByRole("region", {
      name: "Decision Card: Approve rollout window from Release Readiness Sync",
    });
    await user.click(
      within(card).getByRole("button", { name: "Choose alternative" }),
    );
    const picker = within(card).getByRole("form", {
      name: "Choose alternative",
    });
    // No option is preselected, so an alternative is always a deliberate choice.
    for (const radio of within(picker).getAllByRole("radio")) {
      expect(radio).not.toBeChecked();
    }
    await user.click(
      within(picker).getByRole("radio", { name: "Defer until tomorrow" }),
    );
    expect(
      within(picker).getByRole("radio", { name: "Defer until tomorrow" }),
    ).toBeChecked();
    await user.click(within(picker).getByRole("button", { name: "Cancel" }));
    expect(within(card).getByRole("button", { name: "Accept" })).toBeVisible();

    await user.click(
      await screen.findByRole("link", { name: "Open in Comms" }),
    );
    expect(history.location.pathname).toBe("/comms");
    expect(history.location.search).toContain("room_active_1");
  });

  it("renders the same composer in /comms and /chat, with no mention chips and no context controls in rooms", async () => {
    const { client } = createCommsMockHarness();

    /** The controls of the form around the message box, minus the one only /chat has. */
    function composerControls() {
      const { form } = screen.getByRole<HTMLTextAreaElement>("textbox", {
        name: /^(Room message$|Message )/,
      });
      return Array.from(form!.elements)
        .filter((el) => el.textContent !== "Compact")
        .map((el) => [
          (el as HTMLButtonElement | HTMLTextAreaElement).type,
          el.textContent,
          el.getAttribute("title"),
        ]);
    }

    const roomRender = render(
      <App
        apiClient={client}
        history={createMemoryHistory({
          initialEntries: ["/comms?room=room_paused_limit"],
        })}
      />,
    );
    const form = await screen.findByRole("form", { name: "Chime in to room" });
    // The message box, Commands, and Send, and nothing else: no mention chips above it.
    const roomControls = composerControls();
    expect(roomControls).toEqual([
      ["textarea", "", null],
      ["button", "/Commands", "Slash commands & skills (/)"],
      ["submit", "Send", null],
    ]);
    // Commands stays available while the attention banner is showing.
    expect(screen.getByLabelText("Room attention banner")).toBeVisible();
    const commands = within(form).getByRole("button", {
      name: "Commands and skills",
    });
    expect(commands).toBeEnabled();
    expect(screen.queryByLabelText(/^Context window/)).toBeNull();
    roomRender.unmount();

    render(
      <App
        apiClient={client}
        history={createMemoryHistory({
          initialEntries: ["/chat?session=chat_1"],
        })}
      />,
    );
    await screen.findByRole("button", { name: "Commands and skills" });
    expect(composerControls()).toEqual(roomControls);
    expect(screen.getByLabelText(/^Context window/)).toBeInTheDocument();
  });

  it("offers what can be done with a room above its transcript", async () => {
    const { client } = createCommsMockHarness();
    render(
      <App
        apiClient={client}
        history={createMemoryHistory({
          initialEntries: ["/comms?room=room_paused_limit"],
        })}
      />,
    );
    const heading = await screen.findByRole("heading", {
      name: "Architecture Budget Review",
    });
    const pane = within(
      screen.getByRole("region", { name: "Agent communication room" }),
    );
    const transcript = pane.getByRole("log", { name: "Multi-agent transcript" });
    const [resume, resumeInBanner] = pane.getAllByRole("button", {
      name: "Continue (+20 turns)",
    });
    const invite = pane.getByRole("button", { name: "Invite Agent" });
    const close = pane.getByRole("button", { name: "Close Room" });
    for (const action of [resume!, invite, close]) {
      await waitFor(() => expect(action).toBeEnabled());
    }
    expectInOrder(heading, resume!, invite, close, transcript);
    // Continuing is also offered where the banner says why the room paused.
    expect(
      pane.getByRole("status", { name: "Room attention banner" }),
    ).toContainElement(resumeInBanner!);
    expect(pane.queryByRole("button", { name: "Pause" })).toBeNull();
    expect(screen.getByRole("button", { name: "New Room" })).toBeEnabled();
  });

  it("offers what can be done with a chat below its transcript", async () => {
    const { client } = createCommsMockHarness();
    render(
      <App
        apiClient={client}
        history={createMemoryHistory({
          initialEntries: ["/chat?session=chat_1"],
        })}
      />,
    );
    const dock = await screen.findByRole("group", { name: "Chat actions" });
    expect(
      within(dock)
        .getAllByRole("button")
        .map((button) => button.textContent),
    ).toEqual([
      "Rename",
      expect.stringMatching(/^(Pin|Unpin)$/),
      "Snooze",
      "Archive",
    ]);
    expectInOrder(screen.getByRole("log"), dock);
    expect(screen.getByRole("button", { name: "New Chat" })).toBeEnabled();
  });

  describe("inline questions", () => {
    const roomQuestion = (overrides: Partial<AgentQuestionItem> = {}) =>
      makeQuestion({
        source_kind: "comms",
        chat_session_id: undefined,
        comms_room_id: "room_active_1",
        comms_room_title: "Release Readiness Sync",
        // Between the room's two messages.
        created_at: "2026-12-27T17:45:00Z",
        ...overrides,
      });

    async function openRoom(
      questions: AgentQuestionItem[],
      room: Partial<CommsRoomSummary> = {},
      url = "/comms?room=room_active_1",
    ) {
      const harness = createCommsMockHarness();
      const base = harness.getRoomDetail("room_active_1")!;
      const save = (items: AgentQuestionItem[]) =>
        harness.setRoomDetail("room_active_1", {
          ...base,
          room: {
            ...base.room,
            ...room,
            pending_question_count: items.filter((q) => q.status === "pending")
              .length,
          },
          questions: items,
        });
      save(questions);
      const answerQuestion = vi.fn<DispatchApiClient["answerQuestion"]>(
        async (id, body) => {
          const answered: AgentQuestionItem = {
            ...questions.find((q) => q.id === id)!,
            status: "answered",
            answers: body.answers,
            answered_at: "2026-12-27T18:05:00Z",
          };
          save(questions.map((q) => (q.id === id ? answered : q)));
          return answered;
        },
      );
      harness.client.answerQuestion = answerQuestion;
      const history = createMemoryHistory({ initialEntries: [url] });
      render(<App apiClient={harness.client} history={history} />);
      await screen.findByRole("heading", { name: "Release Readiness Sync" });
      return { harness, history, save, answerQuestion, user: userEvent.setup() };
    }

    const card = () =>
      screen.findByRole("region", { name: "Pick a rollout plan" });

    it("answers a question in its place in the room transcript", async () => {
      const { user, answerQuestion } = await openRoom([roomQuestion()]);
      const question = await card();
      const before = screen.getByText(/Schema migration passed locally\. Can QA/);
      const after = screen.getByText(/Smoke suite is green/);
      expect(
        question.compareDocumentPosition(before) &
          Node.DOCUMENT_POSITION_PRECEDING,
      ).toBeTruthy();
      expect(
        question.compareDocumentPosition(after) &
          Node.DOCUMENT_POSITION_FOLLOWING,
      ).toBeTruthy();

      await user.click(
        within(question).getByRole("radio", { name: "Canary first" }),
      );
      await user.click(
        within(question).getByRole("button", { name: "Submit answer" }),
      );
      expect(answerQuestion).toHaveBeenCalledExactlyOnceWith(
        "q_1",
        { answers: [{ question_id: "plan", selected_option_ids: ["canary"] }] },
        expect.anything(),
      );
      expect(
        await within(question).findByRole("list", { name: "Selected answers" }),
      ).toHaveTextContent("Canary first");
      expect(within(question).queryByRole("form")).toBeNull();
    });

    it("shows a question as soon as the event stream announces it", async () => {
      const { harness, save } = await openRoom([]);
      const asked = roomQuestion();
      expect(screen.queryByText(asked.title)).toBeNull();
      save([asked]);
      act(() =>
        harness.emitCommsEvent({
          org_id: "org_demo",
          room_id: "room_active_1",
          seq: 30,
          event_type: "question_requested",
          payload_json: { question_id: asked.id, question: asked },
          created_at: asked.created_at,
        }),
      );
      expect(await card()).toBeInTheDocument();
      expect(
        await screen.findByRole("button", {
          name: "Jump to unanswered question (1 pending)",
        }),
      ).toBeInTheDocument();
    });

    it("points the owner-input banner at the question, and at the Inbox once it is dismissed", async () => {
      const room: Partial<CommsRoomSummary> = {
        status: "needs_owner_input",
        escalation_card_id: "card_comms_1",
      };
      const { user, harness, save } = await openRoom([roomQuestion()], room);
      const banner = await screen.findByLabelText("Room attention banner");
      await card();
      await user.click(
        within(banner).getByRole("button", { name: "Answer question" }),
      );
      expect(document.activeElement).toBe(await card());
      expect(
        within(banner).queryByRole("button", { name: "View Decision Card" }),
      ).toBeNull();

      // The decision card outlives a dismissed question, so it still needs a way in.
      const dismissed = roomQuestion({ status: "dismissed" });
      save([dismissed]);
      act(() =>
        harness.emitCommsEvent({
          org_id: "org_demo",
          room_id: "room_active_1",
          seq: 31,
          event_type: "question_answered",
          payload_json: { question_id: dismissed.id, question: dismissed },
          created_at: dismissed.created_at,
        }),
      );
      expect(
        await within(banner).findByRole("button", {
          name: "View Decision Card",
        }),
      ).toBeInTheDocument();
    });

    it("focuses the question a link names", async () => {
      await openRoom(
        [roomQuestion(), roomQuestion({ id: "q_2", title: "Pick a date" })],
        {},
        "/comms?room=room_active_1&question=q_2",
      );
      await waitFor(() =>
        expect(screen.getByRole("region", { name: "Pick a date" })).toHaveFocus(),
      );
    });

    it("returns to the chat that opened the room, when there is one", async () => {
      const { user, history } = await openRoom([], {
        parent_chat_session_id: "chat_1",
      });
      await user.click(
        await screen.findByRole("button", { name: "Back to Chat" }),
      );
      await waitFor(() => expect(history.location.pathname).toBe("/chat"));
      expect(history.location.search).toContain("session=chat_1");
    });

    it("offers no way back for a room the owner opened directly", async () => {
      await openRoom([]);
      expect(screen.queryByRole("button", { name: "Back to Chat" })).toBeNull();
    });
  });
});

describe("Shared comms event stream", () => {
  const ROOM_ID = "room_active_1";

  function renderShell(path: string) {
    const harness = createCommsMockHarness();
    const { client } = harness;
    const updateRoom = (room: Partial<CommsRoomSummary>) => {
      const detail = harness.getRoomDetail(ROOM_ID)!;
      harness.setRoomDetail(ROOM_ID, {
        ...detail,
        room: { ...detail.room, ...room },
      });
    };
    // Keeps ROOM_ID the only room that can need attention.
    const listRooms = vi.mocked(client.listCommsRooms).getMockImplementation()!;
    vi.mocked(client.listCommsRooms).mockImplementation(async (params, signal) => {
      const list = await listRooms(params, signal);
      return { ...list, rooms: list.rooms.filter((r) => r.id === ROOM_ID) };
    });
    const loadDashboard = vi.mocked(client.getDashboard).getMockImplementation()!;
    let inboxCount = 0;
    vi.mocked(client.getDashboard).mockImplementation(async () => {
      const dashboard = await loadDashboard();
      return {
        ...dashboard,
        attention: { ...dashboard.attention, total_attention_count: inboxCount },
      };
    });
    const history = createMemoryHistory({ initialEntries: [path] });
    const view = render(<App apiClient={client} history={history} />);
    return {
      ...view,
      client,
      harness,
      history,
      updateRoom,
      /** Changes what the server reports, without telling the page. */
      setAttention(pending: number, room: Partial<CommsRoomSummary> = {}) {
        inboxCount = pending;
        updateRoom({ pending_question_count: pending, ...room });
      },
      emit(eventType: string, payload: Record<string, unknown> = {}) {
        act(() =>
          harness.emitCommsEvent({
            org_id: "org_demo",
            room_id: ROOM_ID,
            event_type: eventType,
            payload_json: { room_id: ROOM_ID, ...payload },
            created_at: "2026-12-27T18:05:00Z",
          }),
        );
      },
      emitSnapshot() {
        this.emit("room_snapshot", { room: harness.getRoomDetail(ROOM_ID)!.room });
      },
    };
  }

  const navLink = (name: RegExp) => screen.getByRole("link", { name });

  async function expectBadges(count: number) {
    const suffix = count > 0 ? String(count) : "";
    // Well under the 20s poll, so only the stream can explain the change.
    await waitFor(
      () => {
        expect(navLink(/^Rooms/)).toHaveTextContent(
          new RegExp(`^Rooms${suffix}$`),
        );
        expect(navLink(/^Inbox/)).toHaveTextContent(
          new RegExp(`^Inbox${suffix}$`),
        );
      },
      { timeout: 3_000 },
    );
  }

  async function streamOpened(client: DispatchApiClient) {
    await waitFor(() =>
      expect(client.openCommsEventsStream).toHaveBeenCalledTimes(1),
    );
    await waitFor(() => expect(client.listCommsRooms).toHaveBeenCalled());
  }

  it.each([
    ["question_requested", "question_answered", {}, {}],
    [
      "room_escalated",
      "room_closed",
      { status: "needs_owner_input" },
      { status: "closed" },
    ],
  ] as const)(
    "updates both header badges on %s and clears them on %s while on /chat",
    async (raised, cleared, raisedRoom, clearedRoom) => {
      const shell = renderShell("/chat");
      await streamOpened(shell.client);
      await expectBadges(0);

      shell.setAttention(1, raisedRoom);
      shell.emit(raised);
      await expectBadges(1);

      shell.setAttention(0, clearedRoom);
      shell.emit(cleared);
      await expectBadges(0);

      expect(shell.history.location.pathname).toBe("/chat");
      expect(shell.client.openCommsEventsStream).toHaveBeenCalledTimes(1);
    },
  );

  it("refreshes both badges after a reconnect and after a repeat snapshot", async () => {
    const shell = renderShell("/chat");
    await streamOpened(shell.client);
    shell.emitSnapshot();
    await expectBadges(0);

    shell.setAttention(1);
    act(() => {
      shell.harness.emitCommsState("reconnecting");
      shell.harness.emitCommsState("open");
    });
    await expectBadges(1);

    shell.emitSnapshot();
    shell.setAttention(0);
    shell.emitSnapshot();
    await expectBadges(0);
  });

  it("refreshes the room badge when a chat turn opens a room", async () => {
    const shell = renderShell("/chat");
    await streamOpened(shell.client);
    await waitFor(() =>
      expect(shell.client.openGlobalChatStream).toHaveBeenCalled(),
    );
    const [session] = (await shell.client.listChatSessions()).sessions;
    const before = vi.mocked(shell.client.listCommsRooms).mock.calls.length;
    act(() =>
      vi.mocked(shell.client.openGlobalChatStream).mock.lastCall![0].onEvent({
        ...session!,
        session_id: session!.id,
        kind: "comms_room_opened",
        timestamp: "2026-12-27T18:05:00Z",
      } as unknown as OrgChatStreamEvent),
    );
    await waitFor(() =>
      expect(
        vi.mocked(shell.client.listCommsRooms).mock.calls.length,
      ).toBeGreaterThan(before),
    );
  });

  it("keeps one connection across /chat and /comms and still delivers live room events", async () => {
    const shell = renderShell("/chat");
    const user = userEvent.setup();
    await streamOpened(shell.client);

    const visitComms = async (reply: string) => {
      await user.click(navLink(/^Rooms/));
      await screen.findByRole("textbox", { name: /message/i });
      const turnId = `rturn_${reply}`;
      shell.emit("turn_started", {
        turn_id: turnId,
        target_agent_id: "agent_ceo",
        target_agent_name: "Chief Executive",
      });
      shell.emit("delta_text", {
        turn_id: turnId,
        target_agent_id: "agent_ceo",
        delta: reply,
      });
      expect(await screen.findByText(reply)).toBeInTheDocument();
    };

    await visitComms("first-visit-reply");
    await user.click(navLink(/^Direct/));
    await waitFor(() => expect(shell.history.location.pathname).toBe("/chat"));

    // Changed while no comms view was listening; the cached room must not hide it.
    shell.updateRoom({ title: "Renamed while away" });
    shell.emit("message_posted");
    await visitComms("second-visit-reply");
    expect(
      (await screen.findAllByText("Renamed while away")).length,
    ).toBeGreaterThan(0);

    expect(shell.client.openCommsEventsStream).toHaveBeenCalledTimes(1);
    const { close } = vi.mocked(shell.client.openCommsEventsStream).mock
      .results[0]!.value;
    expect(close).not.toHaveBeenCalled();
    shell.unmount();
    expect(close).toHaveBeenCalledTimes(1);
  });

  it("refreshes the Inbox once per approval that has a card, also while on /comms", async () => {
    const shell = renderShell(`/comms?room=${ROOM_ID}`);
    await streamOpened(shell.client);
    await screen.findByRole("textbox", { name: /message/i });

    const invalidate = vi.spyOn(QueryClient.prototype, "invalidateQueries");
    onTestFinished(() => invalidate.mockRestore());
    const refreshesOf = (key: string) =>
      invalidate.mock.calls.filter(([f]) => f?.queryKey?.[0] === key).length;

    shell.emit("approval_requested", {
      decision_card_id: "card_1",
      backed_by_inbox: false,
    });
    shell.emit("approval_resolved", {});
    expect(refreshesOf("inbox")).toBe(0);

    shell.emit("approval_requested", {
      decision_card_id: "card_2",
      backed_by_inbox: true,
    });
    for (const key of ["inbox", "decision-cards"]) {
      expect(refreshesOf(key)).toBe(1);
    }
    shell.emit("approval_resolved", { decision_card_id: "card_2" });
    for (const key of ["inbox", "decision-cards"]) {
      expect(refreshesOf(key)).toBe(2);
    }
    // The Dashboard is refreshed once for the burst.
    expect(refreshesOf("dashboard")).toBe(0);
    await waitFor(() => expect(refreshesOf("dashboard")).toBe(1));
  });

  it("refetches the open room on lag even when its first snapshot was outdated before /comms opened", async () => {
    const shell = renderShell("/chat");
    await streamOpened(shell.client);
    shell.emitSnapshot();
    shell.emit("message_posted");

    await userEvent.setup().click(navLink(/^Rooms/));
    await screen.findByRole("textbox", { name: /message/i });
    const { mock } = vi.mocked(shell.client.getCommsRoomDetail);
    const before = mock.calls.length;
    // Identical to the cached room, so only lag recovery explains a refetch.
    shell.emitSnapshot();
    await waitFor(() => expect(mock.calls.length).toBeGreaterThan(before));
  });

  it("refetches the open room when a snapshot differs only in pending approvals", async () => {
    const shell = renderShell(`/comms?room=${ROOM_ID}`);
    await streamOpened(shell.client);
    await screen.findByRole("textbox", { name: /message/i });
    const { mock } = vi.mocked(shell.client.getCommsRoomDetail);
    const before = mock.calls.length;
    shell.updateRoom({ pending_approval_count: 1 });
    // The first snapshot of a connection, so lag recovery does not explain the refetch.
    shell.emitSnapshot();
    await waitFor(() => expect(mock.calls.length).toBeGreaterThan(before));
  });

  it("reopens a stream that gave up once /comms is opened", async () => {
    const shell = renderShell("/chat");
    await streamOpened(shell.client);
    act(() => shell.harness.emitCommsState("error"));
    await userEvent.setup().click(navLink(/^Rooms/));
    await waitFor(() =>
      expect(shell.client.openCommsEventsStream).toHaveBeenCalledTimes(2),
    );
    const { close } = vi.mocked(shell.client.openCommsEventsStream).mock
      .results[0]!.value;
    expect(close).toHaveBeenCalledTimes(1);
  });
});

describe("AgentCommsView outside ShellLayout", () => {
  it("opens and closes its own stream", async () => {
    const { client, emitCommsEvent } = createCommsMockHarness();
    const router = createRouter({
      routeTree: createRootRoute({
        component: () => <AgentCommsView initialSearch={{ room: "room_active_1" }} />,
      }),
      history: createMemoryHistory({ initialEntries: ["/"] }),
    });
    const view = render(
      <WorkspaceApiProvider client={client}>
        <QueryClientProvider client={new QueryClient()}>
          <RouterProvider router={router as never} />
        </QueryClientProvider>
      </WorkspaceApiProvider>,
    );
    await waitFor(() =>
      expect(client.openCommsEventsStream).toHaveBeenLastCalledWith(
        expect.objectContaining({ orgId: "org_demo" }),
      ),
    );
    await screen.findByRole("textbox", { name: /message/i });
    for (const [event_type, delta] of [
      ["turn_started", undefined],
      ["delta_text", "standalone-reply"],
    ] as const) {
      act(() =>
        emitCommsEvent({
          org_id: "org_demo",
          room_id: "room_active_1",
          turn_id: "rturn_own",
          event_type,
          payload_json: {
            turn_id: "rturn_own",
            target_agent_id: "agent_ceo",
            target_agent_name: "Chief Executive",
            delta,
          },
          created_at: "2026-12-27T18:05:00Z",
        }),
      );
    }
    expect(await screen.findByText("standalone-reply")).toBeInTheDocument();

    view.unmount();
    for (const { value } of vi.mocked(client.openCommsEventsStream).mock.results) {
      expect(value.close).toHaveBeenCalledTimes(1);
    }
  });
});

describe("createCommsStreamHub", () => {
  const event = (event_type: string, room_id = "room_1"): CommsStreamEvent => ({
    org_id: "org_demo",
    room_id,
    event_type,
    payload_json:
      event_type === "room_snapshot"
        ? {
            room: { id: room_id, title: "Room", status: "active", participants: [] },
          }
        : {},
    created_at: "2026-12-27T18:00:00Z",
  });

  it("tells lag-recovery snapshots from the greeting of each connection", () => {
    const hub = createCommsStreamHub();
    const onEvent = vi.fn();
    hub.subscribe({ onEvent });
    const snapshotIsRecovery = (room_id: string) => {
      const returned = hub.publishEvent(event("room_snapshot", room_id));
      expect(onEvent.mock.lastCall![1]).toBe(returned);
      return returned;
    };

    expect(snapshotIsRecovery("room_1")).toBe(false);
    expect(snapshotIsRecovery("room_2")).toBe(false);
    // A repeat ends the greeting, and so does any live event.
    expect(snapshotIsRecovery("room_1")).toBe(true);
    expect(snapshotIsRecovery("room_new")).toBe(true);
    for (const startOver of [
      () => hub.reset(),
      () => hub.publishState("reconnecting"),
      () => hub.publishState("error"),
    ]) {
      startOver();
      expect(snapshotIsRecovery("room_1")).toBe(false);
      expect(hub.publishEvent(event("turn_started", "room_1"))).toBe(false);
      expect(snapshotIsRecovery("room_new")).toBe(true);
    }
  });

  it("replays state and current snapshots to late listeners until they are outdated", () => {
    const hub = createCommsStreamHub();
    hub.publishState("open");
    hub.publishEvent(event("room_snapshot", "room_1"));
    const latest = event("room_snapshot", "room_1");
    hub.publishEvent(latest);
    hub.publishEvent(event("room_snapshot", "room_2"));
    hub.publishEvent(event("room_closed", "room_2"));

    const late = { onEvent: vi.fn(), onStateChange: vi.fn() };
    const unsubscribe = hub.subscribe(late);
    expect(late.onStateChange.mock.calls).toEqual([["open"]]);
    expect(late.onEvent.mock.calls).toEqual([[latest]]);

    unsubscribe();
    expect(hub.hasListeners()).toBe(false);
    hub.publishState("reconnecting");
    expect(late.onStateChange).toHaveBeenCalledTimes(1);

    const afterDrop = { onEvent: vi.fn(), onStateChange: vi.fn() };
    hub.subscribe(afterDrop);
    expect(afterDrop.onStateChange.mock.calls).toEqual([["reconnecting"]]);
    expect(afterDrop.onEvent).not.toHaveBeenCalled();
  });
});

describe("Agent Rooms when a refresh fails", () => {
  const room = makeCommsRoom({ title: "Release sync" });
  const ownerMessage: CommsMessageItem = {
    id: "cmsg_1",
    room_id: room.id,
    seq: 1,
    sender_kind: "owner",
    sender_name: "Owner",
    content: "Ship on Monday.",
    mentioned_agent_ids: [],
    created_at: NOW,
  };
  const turn: CommsTurnItem = {
    id: "cturn_1",
    room_id: room.id,
    triggered_by_message_id: ownerMessage.id,
    target_agent_id: "agent_1",
    target_agent_name: "Ada",
    status: "running",
    created_at: NOW,
    started_at: NOW,
  };
  const detail: CommsRoomDetailResponse = {
    room,
    participants: [],
    messages: [ownerMessage],
    turns: [turn],
    events: [],
  };
  const offline = apiError(503, "The store is offline.");

  /** Opens the room while Ada's turn streams into it, and then takes the store offline. */
  async function openDuringOutage() {
    const workspace = createFakeWorkspace(
      { commsRooms: [room] },
      { getCommsRoomDetail: async () => detail },
    );
    const { client, commsStream } = workspace;
    const { user } = renderApp(`/comms?room=${room.id}`, client);
    const list = await screen.findByLabelText("Agent rooms list");
    const pane = screen.getByRole("region", {
      name: "Agent communication room",
    });
    await within(list).findByText("Release sync");
    await within(pane).findByText("Ship on Monday.");
    await waitFor(() => expect(commsStream.openCount()).toBe(1));

    let seq = 1;
    const emit = (event_type: string, payload_json: object = {}) =>
      commsStream.emit(
        makeCommsEvent({
          event_type,
          room_id: room.id,
          turn_id: turn.id,
          seq: (seq += 1),
          payload_json: { turn_id: turn.id, ...payload_json },
        }),
      );
    emit("delta_text", { delta: "Tagging the " });
    emit("delta_text", { delta: "release now" });
    expect(within(pane).getByText("Tagging the release now")).toBeVisible();

    const listRooms = client.listCommsRooms.getMockImplementation()!;
    client.listCommsRooms.mockRejectedValue(offline);
    client.getCommsRoomDetail.mockRejectedValue(offline);
    return { client, user, list, pane, emit, listRooms };
  }

  it("keeps the room list and the open transcript, each with its own Retry", async () => {
    const { client, user, list, pane, emit, listRooms } =
      await openDuringOutage();
    emit("turn_queued", { turn_id: "cturn_2" });
    const listAlert = await within(list).findByRole("alert");
    const paneAlert = await within(pane).findByRole("alert");
    expect(listAlert).toHaveTextContent(
      "Unable to refresh rooms: The store is offline.",
    );
    expect(paneAlert).toHaveTextContent(
      "Unable to refresh this room: The store is offline.",
    );
    expect(within(list).getByText("Release sync")).toBeInTheDocument();
    expect(within(pane).getByText("Ship on Monday.")).toBeInTheDocument();
    const live = within(pane).getByRole("article", {
      name: "Live response from Ada",
    });
    expect(live).toHaveTextContent("Tagging the release now");
    // The stream goes on under the banner.
    emit("delta_text", { delta: ", both regions" });
    expect(live).toHaveTextContent("Tagging the release now, both regions");

    client.listCommsRooms.mockImplementation(listRooms);
    client.getCommsRoomDetail.mockResolvedValue(detail);
    for (const [region, alert] of [
      [list, listAlert],
      [pane, paneAlert],
    ] as const) {
      await user.click(within(alert).getByRole("button", { name: "Retry" }));
      await waitFor(() =>
        expect(within(region).queryByRole("alert")).toBeNull(),
      );
    }
  });

  it.each([
    ["turn_failed", "failed", "Failed"],
    ["turn_interrupted", "interrupted", "Interrupted"],
    ["turn_cancelled", "cancelled", "Cancelled"],
  ] as const)(
    "keeps what a turn streamed after a %s, until the room shows how it ended",
    async (eventType, status, label) => {
      const { client, user, list, pane, emit } = await openDuringOutage();
      emit("tool_call_started", { call_id: "call_1", tool_name: "git_tag" });
      expect(within(pane).getByText("git_tag")).toBeVisible();
      expect(within(list).getByLabelText("Agent turn running")).toBeVisible();
      emit(eventType);
      const alert = await within(pane).findByRole("alert");

      const ended = within(pane).getByRole("article", {
        name: "Ended response from Ada",
      });
      expect(ended).toHaveTextContent("Tagging the release now");
      expect(within(ended).getByText(label)).toBeVisible();
      // It is over, whatever it was doing.
      for (const sign of ["Responding…", "Running", "git_tag"]) {
        expect(within(pane).queryByText(sign)).toBeNull();
      }
      expect(within(list).queryByLabelText("Agent turn running")).toBeNull();

      // Another refetch that fails changes nothing.
      client.getCommsRoomDetail.mockClear();
      await user.click(within(alert).getByRole("button", { name: "Retry" }));
      await waitFor(() =>
        expect(client.getCommsRoomDetail).toHaveBeenCalledOnce(),
      );
      await act(async () => {});
      expect(ended).toBeInTheDocument();

      client.getCommsRoomDetail.mockResolvedValue({
        ...detail,
        turns: [
          {
            ...turn,
            status,
            error_message: "The provider hung up.",
            completed_at: NOW,
          },
        ],
      });
      await user.click(
        within(await within(pane).findByRole("alert")).getByRole("button", {
          name: "Retry",
        }),
      );
      expect(
        await within(pane).findByText("The provider hung up."),
      ).toBeVisible();
      expect(within(pane).queryByText("Tagging the release now")).toBeNull();
      expect(within(pane).queryByRole("alert")).toBeNull();
    },
  );

  it("does not repeat a reply that was posted during the outage", async () => {
    const { pane, emit } = await openDuringOutage();
    emit("message_posted", {
      message: {
        ...ownerMessage,
        id: "cmsg_2",
        seq: 2,
        sender_kind: "agent",
        sender_agent_id: "agent_1",
        sender_name: "Ada",
        content: "Tagging the release now",
      } satisfies CommsMessageItem,
    });
    emit("turn_completed");
    emit("delta_text", { delta: "straggler" });
    await within(pane).findByRole("alert");

    expect(within(pane).getAllByText("Tagging the release now")).toHaveLength(
      1,
    );
    expect(
      within(pane).queryByRole("article", { name: /response from/ }),
    ).toBeNull();
  });

  it("does not show a turn as running again for text that trails in after its end", async () => {
    const { list, pane, emit } = await openDuringOutage();
    const spinner = () => within(list).queryByLabelText("Agent turn running");
    expect(spinner()).toBeVisible();
    emit("message_posted", {
      message: {
        ...ownerMessage,
        id: "cmsg_2",
        seq: 2,
        sender_kind: "agent",
        sender_agent_id: "agent_1",
        sender_name: "Ada",
        content: "Tagging the release now",
      } satisfies CommsMessageItem,
    });
    emit("turn_completed");
    await within(pane).findByRole("alert");
    expect(spinner()).toBeNull();

    emit("delta_text", { delta: "straggler" });
    expect(spinner()).toBeNull();
  });

  it("does not show a turn of another room as running again either", async () => {
    const other = makeCommsRoom({ id: "room_other", title: "Incident review" });
    const { client, commsStream } = createFakeWorkspace(
      { commsRooms: [room, other] },
      { getCommsRoomDetail: async () => detail },
    );
    renderApp(`/comms?room=${room.id}`, client);
    const row = await screen.findByRole("button", { name: /Incident review/ });
    await screen.findByText("Ship on Monday.");
    await waitFor(() => expect(commsStream.openCount()).toBe(1));
    const emit = (event_type: string, seq: number, payload_json: object = {}) =>
      commsStream.emit(
        makeCommsEvent({
          event_type,
          room_id: other.id,
          turn_id: "cturn_9",
          seq,
          payload_json: { turn_id: "cturn_9", ...payload_json },
        }),
      );
    const spinner = () => within(row).queryByLabelText("Agent turn running");

    emit("delta_text", 2, { delta: "Looking" });
    expect(spinner()).toBeVisible();
    emit("turn_completed", 3);
    expect(spinner()).toBeNull();
    emit("delta_text", 4, { delta: "straggler" });
    expect(spinner()).toBeNull();
  });

  it.each([
    ["reported", "kept"],
    ["missed", "kept"],
    ["missed", "dropped"],
  ])(
    "does not show a turn as running again after leaving its room, with its end %s by the stream and the room %s by the cache",
    async (end, cached) => {
      const other = makeCommsRoom({ id: "room_other", title: "Incident review" });
      let current = detail;
      const { client, commsStream } = createFakeWorkspace(
        { commsRooms: [{ ...room, active_turn_count: 0 }, other] },
        {
          getCommsRoomDetail: async (id) =>
            id === other.id ? { ...detail, room: other, turns: [] } : current,
        },
      );
      const queryClient = new QueryClient({
        defaultOptions: { queries: { retry: false } },
      });
      if (cached === "dropped") {
        // As when a room was left for longer than the cache keeps it.
        queryClient.setQueryDefaults(["comms-room-detail"], { gcTime: 0 });
      }
      const user = userEvent.setup();
      render(
        <App
          apiClient={client}
          queryClient={queryClient}
          history={createMemoryHistory({
            initialEntries: [`/comms?room=${room.id}`],
          })}
        />,
      );
      const row = await screen.findByRole("button", { name: /Release sync/ });
      await screen.findByText("Ship on Monday.");
      await waitFor(() => expect(commsStream.openCount()).toBe(1));
      let seq = 1;
      const emit = (event_type: string, payload_json: object = {}) =>
        commsStream.emit(
          makeCommsEvent({
            event_type,
            room_id: room.id,
            turn_id: turn.id,
            seq: (seq += 1),
            payload_json: { turn_id: turn.id, ...payload_json },
          }),
        );
      const spinner = () => within(row).queryByLabelText("Agent turn running");
      emit("delta_text", { delta: "Tagging" });
      expect(spinner()).toBeVisible();

      // The room is loaded again, and shows how the turn ended.
      current = {
        ...detail,
        messages: [
          ownerMessage,
          {
            ...ownerMessage,
            id: "cmsg_2",
            seq: 2,
            sender_kind: "agent",
            sender_agent_id: "agent_1",
            sender_name: "Ada",
            content: "The release is tagged.",
          },
        ],
        // More than are remembered of a room, with the newest last.
        turns: [
          ...Array.from({ length: 60 }, (_, index) => `cturn_old_${index}`),
          turn.id,
        ].map((id) => ({
          ...turn,
          id,
          status: "completed",
          completed_at: NOW,
        })),
      };
      emit(end === "reported" ? "turn_completed" : "participant_invited");
      await screen.findByText("The release is tagged.");
      expect(spinner()).toBeNull();

      await user.click(screen.getByRole("button", { name: /Incident review/ }));
      await screen.findByRole("heading", { name: "Incident review" });
      await waitFor(() =>
        expect(
          queryClient.getQueriesData({
            queryKey: ["comms-room-detail", room.id],
          }),
        ).toHaveLength(cached === "dropped" ? 0 : 1),
      );
      emit("delta_text", { delta: "straggler" });
      expect(spinner()).toBeNull();

      await user.click(row);
      await screen.findByText("The release is tagged.");
      expect(screen.queryByText(/straggler/)).toBeNull();
      expect(spinner()).toBeNull();
    },
  );

  it.each(["never opened", "dropped by the cache"])(
    "does not show a turn of a room that was %s as running again once many other rooms had turns end",
    async (kind) => {
      const other = makeCommsRoom({ id: "room_other", title: "Incident review" });
      const { client, commsStream } = createFakeWorkspace(
        { commsRooms: [room, other] },
        {
          getCommsRoomDetail: async (id) =>
            id === other.id ? { ...detail, room: other, turns: [] } : detail,
        },
      );
      const queryClient = new QueryClient({
        defaultOptions: { queries: { retry: false } },
      });
      queryClient.setQueryDefaults(["comms-room-detail"], { gcTime: 0 });
      const user = userEvent.setup();
      const start = kind === "never opened" ? room : other;
      render(
        <App
          apiClient={client}
          queryClient={queryClient}
          history={createMemoryHistory({
            initialEntries: [`/comms?room=${start.id}`],
          })}
        />,
      );
      const row = await screen.findByRole("button", { name: /Incident review/ });
      await screen.findByRole("heading", { name: start.title });
      await screen.findByText("Ship on Monday.");
      await waitFor(() => expect(commsStream.openCount()).toBe(1));
      if (start === other) {
        await user.click(screen.getByRole("button", { name: /Release sync/ }));
        await screen.findByRole("heading", { name: room.title });
      }
      await waitFor(() =>
        expect(
          queryClient.getQueryData(["comms-room-detail", other.id]),
        ).toBeUndefined(),
      );

      let seq = 1;
      const event = (
        event_type: string,
        room_id: string,
        turn_id: string,
        payload_json: object = {},
      ) =>
        makeCommsEvent({
          event_type,
          room_id,
          turn_id,
          seq: (seq += 1),
          payload_json: { turn_id, ...payload_json },
        });
      const spinner = () => within(row).queryByLabelText("Agent turn running");

      commsStream.emit(
        event("delta_text", other.id, "cturn_9", { delta: "Looking" }),
      );
      expect(spinner()).toBeVisible();
      // Both arrive before anything is rendered.
      commsStream.emit(
        event("turn_completed", other.id, "cturn_9"),
        event("delta_text", other.id, "cturn_9", { delta: "straggler" }),
      );
      expect(spinner()).toBeNull();
      commsStream.emit(
        event("delta_text", other.id, "cturn_9", { delta: "another" }),
      );
      expect(spinner()).toBeNull();

      // More rooms than ended turns are remembered of, so that this one is forgotten.
      commsStream.emit(
        ...Array.from({ length: 25 }, (_, index) =>
          event("turn_completed", `room_busy_${index}`, `cturn_busy_${index}`),
        ),
      );
      expect(spinner()).toBeNull();
    },
  );

  it("goes on saying so while the stream adds to the room", async () => {
    const { client, user, pane, emit } = await openDuringOutage();
    emit("turn_queued", { turn_id: "cturn_2" });
    const alert = await within(pane).findByRole("alert");

    // The refetch that each event asks for does not answer, so it cannot repeat the error.
    client.getCommsRoomDetail.mockReturnValue(new Promise(() => {}));
    emit("message_posted", {
      message: { ...ownerMessage, id: "cmsg_2", seq: 2, content: "Hold on." },
    });
    expect(await within(pane).findByText("Hold on.")).toBeVisible();
    expect(alert).toBeInTheDocument();
    emit("question_requested", {
      question: makeQuestion({ source_kind: "comms", comms_room_id: room.id }),
    });
    expect(
      await within(pane).findByRole("region", { name: "Pick a rollout plan" }),
    ).toBeVisible();
    expect(alert).toBeInTheDocument();

    client.getCommsRoomDetail.mockRejectedValue(offline);
    emit("turn_queued", { turn_id: "cturn_3" });
    const retry = within(alert).getByRole("button", { name: "Retry" });
    await waitFor(() => expect(retry).toBeEnabled());
    client.getCommsRoomDetail.mockResolvedValue(detail);
    await user.click(retry);
    await waitFor(() => expect(within(pane).queryByRole("alert")).toBeNull());
  });

  it("goes on saying so while the owner writes", async () => {
    const { client, user, list, pane, emit } = await openDuringOutage();
    emit("turn_queued", { turn_id: "cturn_2" });
    const alerts = [
      await within(list).findByRole("alert"),
      await within(pane).findByRole("alert"),
    ];

    // No refetch may bring back an alert that the answer took away.
    client.listCommsRooms.mockReturnValue(new Promise(() => {}));
    client.getCommsRoomDetail.mockReturnValue(new Promise(() => {}));
    client.postCommsRoomMessage.mockResolvedValue({
      room: { ...room, title: "Release sync, day 2" },
      message: { ...ownerMessage, id: "cmsg_2", seq: 2, content: "Hold on." },
      enqueued_turns: [],
      auto_paused: false,
    });
    await user.type(within(pane).getByLabelText("Room message"), "Hold on.");
    await user.click(within(pane).getByRole("button", { name: "Send" }));
    expect(
      await within(pane).findByText("Hold on.", { selector: "p" }),
    ).toBeVisible();
    expect(within(list).getByText("Release sync, day 2")).toBeVisible();
    for (const alert of alerts) expect(alert).toBeInTheDocument();
  });

  it("starts a list that never loaded with a new room", async () => {
    const { client } = createFakeWorkspace(
      {},
      {
        createCommsRoom: async () => detail,
        getCommsRoomDetail: async () => detail,
      },
    );
    client.listCommsRooms.mockRejectedValue(offline);
    const { user } = renderApp("/comms", client);
    const list = await screen.findByLabelText("Agent rooms list");
    await within(list).findByText("The store is offline.");

    client.listCommsRooms.mockReturnValue(new Promise(() => {}));
    await user.click(screen.getByRole("button", { name: "New Room" }));
    const dialog = screen.getByRole("dialog", { name: "New Agent Room" });
    await user.type(within(dialog).getByLabelText("Room Title"), room.title);
    await user.click(within(dialog).getByText("Ada Builder"));
    await user.click(
      within(dialog).getByRole("button", { name: "Create Room" }),
    );
    expect(await within(list).findByText("Release sync")).toBeVisible();
  });

  it("does not bring back a turn that the room already shows as ended", async () => {
    const { client, pane, emit } = await openDuringOutage();
    const failed: CommsRoomDetailResponse = {
      ...detail,
      turns: [
        {
          ...turn,
          status: "failed",
          error_message: "The provider hung up.",
          completed_at: NOW,
        },
      ],
    };
    client.getCommsRoomDetail.mockResolvedValue(failed);
    // Some other event refetches the room before the end of the turn is reported.
    emit("turn_queued", { turn_id: "cturn_2" });
    await within(pane).findByText("The provider hung up.");
    client.getCommsRoomDetail.mockClear();
    emit("delta_text", { delta: "late" });
    emit("turn_failed");
    await waitFor(() => expect(client.getCommsRoomDetail).toHaveBeenCalled());
    await act(async () => {});

    expect(
      within(pane).queryByRole("article", { name: /response from/ }),
    ).toBeNull();
  });
});

describe("Agent Rooms that fail to load", () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  /** Opens the page while the rooms cannot be read, with the event stream still connecting. */
  async function openWithoutRooms(status: number) {
    const room = makeCommsRoom({ title: "Release sync" });
    const { client, commsStream } = createFakeWorkspace(
      { commsRooms: [room] },
      {
        getCommsRoomDetail: async () => ({
          room,
          participants: [],
          messages: [],
          turns: [],
          events: [],
        }),
      },
    );
    const listRooms = client.listCommsRooms.getMockImplementation()!;
    client.listCommsRooms.mockRejectedValue(apiError(status, "Not now."));
    renderApp("/comms", client);
    const list = await screen.findByLabelText("Agent rooms list");
    await within(list).findByText("Not now.");
    await waitFor(() => expect(commsStream.openCount()).toBe(1));
    return {
      list,
      commsStream,
      recover: () => client.listCommsRooms.mockImplementation(listRooms),
      /** Only the page asks for closed rooms. The badges poll for the others. */
      reads: () =>
        client.listCommsRooms.mock.calls.filter(
          ([params]) => typeof params === "object" && params.status === "closed",
        ).length,
    };
  }

  it("are asked for again as soon as the stream shows that the server is there", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    const { list, commsStream, recover, reads } = await openWithoutRooms(503);
    recover();
    commsStream.setState("open");

    // Well before a failed read is repeated.
    await act(() => vi.advanceTimersByTimeAsync(1_000));
    expect(await within(list).findByText("Release sync")).toBeVisible();
    expect(reads()).toBe(2);
  });

  it("are asked for until they load, and then left to the stream", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    const { list, recover, reads } = await openWithoutRooms(503);
    await act(() => vi.advanceTimersByTimeAsync(20_000));
    expect(reads()).toBe(2);
    recover();
    await act(() => vi.advanceTimersByTimeAsync(20_000));
    expect(await within(list).findByText("Release sync")).toBeVisible();
    await act(() => vi.advanceTimersByTimeAsync(60_000));
    expect(reads()).toBe(3);
  });

  it.each([401, 403, 404])(
    "are not asked for again once they were refused with a %i, until something changes",
    async (status) => {
      vi.useFakeTimers({ shouldAdvanceTime: true });
      const { list, commsStream, recover, reads } =
        await openWithoutRooms(status);
      await act(() => vi.advanceTimersByTimeAsync(60_000));
      expect(reads()).toBe(1);

      // Every connection opens with the rooms as they are, and a lagging one repeats them.
      const snapshot = makeCommsEvent({
        event_type: "room_snapshot",
        room_id: "room_1",
        payload_json: {
          room: makeCommsRoom({
            id: "room_1",
            title: "Incident review",
            pending_question_count: 1,
          }),
        },
      });
      for (const states of [["open"], ["reconnecting", "open"]] as const) {
        commsStream.setState(...states);
        commsStream.emit(snapshot, snapshot);
        await act(() => vi.advanceTimersByTimeAsync(10_000));
        expect(reads()).toBe(1);
      }

      recover();
      commsStream.emit(makeCommsEvent({ event_type: "room_created" }));
      await act(() => vi.advanceTimersByTimeAsync(1_000));
      expect(await within(list).findByText("Release sync")).toBeVisible();
      expect(reads()).toBe(2);
    },
  );

  it.each([
    [403, 1],
    [503, 3],
  ])(
    "after a %i are read %i times by a page with a stream of its own",
    async (status, reads) => {
      vi.useFakeTimers({ shouldAdvanceTime: true });
      const { client, commsStream } = createFakeWorkspace();
      client.listCommsRooms.mockRejectedValue(apiError(status, "Not now."));
      renderWithClient(<AgentCommsView />, client);
      await screen.findByText("Not now.");
      await waitFor(() => expect(commsStream.openCount()).toBe(1));
      commsStream.setState("open");
      await act(() => vi.advanceTimersByTimeAsync(1_000));
      commsStream.setState("reconnecting", "open");
      await act(() => vi.advanceTimersByTimeAsync(1_000));
      // One for each status a room can have.
      expect(client.listCommsRooms).toHaveBeenCalledTimes(4 * reads);
    },
  );
});

describe("Creating a room with an opening message", () => {
  const room = makeCommsRoom({ title: "Kickoff" });
  const opening: CommsMessageItem = {
    id: "cmsg_1",
    room_id: room.id,
    seq: 1,
    sender_kind: "owner",
    sender_name: "Owner",
    content: "Kick us off",
    mentioned_agent_ids: ["agent_1"],
    created_at: NOW,
  };
  const reply: CommsMessageItem = {
    ...opening,
    id: "cmsg_2",
    seq: 2,
    sender_kind: "agent",
    sender_agent_id: "agent_1",
    sender_name: "Ada Builder",
    content: "Kicking off",
    mentioned_agent_ids: [],
  };
  const turn: CommsTurnItem = {
    id: "cturn_1",
    room_id: room.id,
    triggered_by_message_id: opening.id,
    target_agent_id: "agent_1",
    target_agent_name: "Ada Builder",
    status: "queued",
    created_at: NOW,
  };
  // How the room was when it was created, and how it is by the time that is answered.
  const created: CommsRoomDetailResponse = {
    room: { ...room, active_turn_count: 1 },
    participants: [],
    messages: [opening],
    turns: [turn],
    events: [],
  };
  const current: CommsRoomDetailResponse = {
    ...created,
    room,
    messages: [opening, reply],
    turns: [{ ...turn, status: "completed", completed_at: NOW }],
  };

  /** Submits the New Room form. The server takes its time to answer. */
  async function submitRoom() {
    const answer = createDeferred<CommsRoomDetailResponse>();
    const { client, commsStream, state } = createFakeWorkspace(
      {},
      {
        createCommsRoom: () => answer.promise,
        getCommsRoomDetail: async () => current,
      },
    );
    const { user } = renderApp("/comms", client);
    await waitFor(() => expect(commsStream.openCount()).toBe(1));
    await user.click(await screen.findByRole("button", { name: "New Room" }));
    const dialog = screen.getByRole("dialog", { name: "New Agent Room" });
    await user.type(within(dialog).getByLabelText("Room Title"), room.title);
    await user.click(within(dialog).getByText("Ada Builder"));
    await user.type(
      within(dialog).getByLabelText("Opening Message (optional)"),
      opening.content,
    );
    await user.click(
      within(dialog).getByRole("button", { name: "Create Room" }),
    );
    return { answer, client, commsStream, dialog, state };
  }

  it("shows the reply of an agent that answered before the room was returned", async () => {
    const { answer, commsStream } = await submitRoom();
    for (const [event_type, payload] of [
      ["turn_started", {}],
      ["message_posted", { message: reply }],
      ["turn_completed", {}],
    ] as const) {
      commsStream.emit(
        makeCommsEvent({
          event_type,
          turn_id: turn.id,
          payload_json: { turn_id: turn.id, ...payload },
        }),
      );
    }

    await act(async () => answer.resolve(created));
    expect(await screen.findByText("Kicking off")).toBeVisible();
    expect(screen.queryByText("Queued next:")).toBeNull();
  });

  it("keeps the room as it was loaded when the answer comes after that", async () => {
    const { answer, client, commsStream, dialog, state } = await submitRoom();
    // The first room there is opens by itself.
    state.commsRooms = [room];
    commsStream.emit(makeCommsEvent({ event_type: "room_created" }));
    expect(await screen.findByText("Kicking off")).toBeVisible();

    // Nothing that is loaded later can make up for showing what is out of date.
    client.getCommsRoomDetail.mockClear();
    client.getCommsRoomDetail.mockReturnValue(new Promise(() => {}));
    client.listCommsRooms.mockReturnValue(new Promise(() => {}));
    await act(async () => answer.resolve(created));
    expect(dialog).not.toBeInTheDocument();
    await waitFor(() => expect(client.getCommsRoomDetail).toHaveBeenCalled());
    expect(screen.getByText("Kicking off")).toBeVisible();
    expect(screen.queryByText("Queued next:")).toBeNull();
    expect(screen.queryByLabelText("Agent turn running")).toBeNull();
  });
});
