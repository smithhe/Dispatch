import { createMemoryHistory } from "@tanstack/react-router";
import { act, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import type {
  CommsEventsStreamOptions,
  DispatchApiClient,
} from "../api/client";
import { App } from "../App";
import type {
  AgentChatEventItem,
  AgentChatMessageItem,
  AgentChatSessionSummary,
  AgentsTeamsResponse,
  CommsMessageItem,
  CommsParticipantItem,
  CommsRoomDetailResponse,
  CommsRoomSummary,
  CommsStreamEvent,
  DashboardResponse,
  InboxCardItem,
} from "../types";

interface CommsTestHarness {
  client: DispatchApiClient;
  emitCommsEvent: (event: CommsStreamEvent) => void;
  getAgentsState: () => AgentsTeamsResponse;
  getRoomDetail: (roomId: string) => CommsRoomDetailResponse | undefined;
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

  const chatMessages: AgentChatMessageItem[] = [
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

  const inboxCards: InboxCardItem[] = [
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
    listCommsRooms: vi.fn(async () => ({
      org_id: "org_demo",
      rooms: Array.from(roomsById.values()).map((d) => d.room),
    })),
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
          ? existing.room.turn_limit + 10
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
    getAgentsState: () => agentsState,
    getRoomDetail: (roomId: string) => roomsById.get(roomId),
  };
}

describe("Agent Comms (/comms), Cross-View Jump Links, and Org Hierarchy Controls", () => {
  it("navigates to /comms with badge count, groups Needs Input / Active / Closed with Focus/Show all, highlights search, and creates a room", async () => {
    const user = userEvent.setup();
    const { client } = createCommsMockHarness();
    const history = createMemoryHistory({ initialEntries: ["/comms"] });

    render(<App apiClient={client} history={history} />);

    // Sidebar nav has Agent Comms right below Chat with attention badge (1 paused room)
    const nav = await screen.findByRole("navigation", {
      name: "Primary navigation",
    });
    const commsLink = within(nav).getByRole("link", { name: /Agent Comms/ });
    expect(commsLink).toHaveAttribute("aria-current", "page");
    expect(
      await within(commsLink).findByLabelText(
        "1 agent comms rooms need attention",
      ),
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
    const marks = document.querySelectorAll("mark.chat-hub-search-mark");
    expect(marks.length).toBeGreaterThan(0);
    expect(marks[0]?.textContent).toBe("Postmortem");
    await user.clear(searchInput);

    // + New Room modal creates room and auto-focuses the room composer
    await user.click(screen.getByRole("button", { name: "New Room" }));
    const dialog = screen.getByRole("dialog", {
      name: "New Agent Comms Room",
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

    await user.click(
      within(dialog).getByRole("button", { name: "Create Room" }),
    );

    await waitFor(() => {
      expect(client.createCommsRoom).toHaveBeenCalledWith(
        expect.objectContaining({
          title: "Deployment Handshake",
          topic: "Align on deployment checklist",
          participant_agent_ids: ["agent_lead", "agent_qa_lead"],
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

    // Transcript cards show formatted model badges & @mentions
    const transcript = screen.getByLabelText("Multi-agent transcript");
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

    // Terminal message_posted + turn_completed clears live overlay and persists message
    act(() => {
      harness.emitCommsEvent({
        org_id: "org_demo",
        room_id: "room_active_1",
        turn_id: "rturn_live_1",
        event_type: "message_posted",
        payload_json: {
          message: {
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
          },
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
    });
  });

  it("supports owner controls (Pause, Continue +10 turns, Close, Invite) and human chime-in with max-2 @mention enforcement", async () => {
    const user = userEvent.setup();
    const { client } = createCommsMockHarness();
    const history = createMemoryHistory({
      initialEntries: ["/comms?room=room_active_1"],
    });

    render(<App apiClient={client} history={history} />);

    expect(
      await screen.findByRole("heading", { name: "Release Readiness Sync" }),
    ).toBeInTheDocument();

    // Max-2 @mention enforcement in human chime-in composer
    const composer = screen.getByRole("form", { name: "Chime in to room" });
    const leadMentionBtn = within(composer).getByRole("button", {
      name: "@Lead Engineer",
    });
    const qaMentionBtn = within(composer).getByRole("button", {
      name: "@QA Lead",
    });
    const ceoMentionBtn = within(composer).getByRole("button", {
      name: "@Chief Executive",
    });

    await user.click(leadMentionBtn);
    await user.click(qaMentionBtn);
    expect(leadMentionBtn).toHaveAttribute("aria-pressed", "true");
    expect(qaMentionBtn).toHaveAttribute("aria-pressed", "true");
    expect(ceoMentionBtn).toBeDisabled();
    expect(
      within(composer).getByText("Maximum 2 mentions per message"),
    ).toBeInTheDocument();

    await user.type(
      within(composer).getByLabelText("Room message"),
      "Please run the final checklist.",
    );
    await user.click(within(composer).getByRole("button", { name: "Send" }));

    await waitFor(() => {
      expect(client.postCommsRoomMessage).toHaveBeenCalledWith(
        "room_active_1",
        {
          content: "Please run the final checklist.",
          mentioned_agent_ids: ["agent_lead", "agent_qa_lead"],
        },
        { orgId: "org_demo" },
      );
    });

    // Invite participant modal
    await user.click(screen.getByRole("button", { name: "+ Invite Agent" }));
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

    // Switch to turn-capped paused room -> Continue (+10 turns) extends budget to 30
    await user.click(screen.getByText("Architecture Budget Review"));
    expect(
      await screen.findByText("Turn limit reached (20 / 20)"),
    ).toBeInTheDocument();
    const banner = screen.getByLabelText("Room attention banner");
    await user.click(
      within(banner).getByRole("button", { name: "Continue (+10 turns)" }),
    );
    await waitFor(() => {
      expect(client.continueCommsRoom).toHaveBeenCalledWith(
        "room_paused_limit",
        { orgId: "org_demo" },
      );
    });
    expect(await screen.findByText("Turn 20 / 30")).toBeInTheDocument();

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

  it("navigates to /comms?room=... from personal /chat comms_room_opened chip and Decision Inbox Open Agent Room link", async () => {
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

    // Navigate to Decision Inbox and verify "Open Agent Room →" link
    const nav = screen.getByRole("navigation", { name: "Primary navigation" });
    await user.click(within(nav).getByRole("link", { name: /Inbox/ }));

    const openRoomBtn = await screen.findByRole("button", {
      name: /Open Agent Room/i,
    });
    await user.click(openRoomBtn);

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
});
