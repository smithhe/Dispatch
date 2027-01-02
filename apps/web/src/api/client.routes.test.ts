import { describe, expect, it, vi } from "vitest";
import {
  createApiClient,
  type ChatStreamSubscription,
  type DispatchApiClient,
} from "./client";

const BASE_URL = "https://dispatch.example.test";

/** A request body. What it holds does not matter to the route, so it fits every method. */
const BODY = {} as never;
const ORG = { orgId: "org_1" };
/** The JSON response below ends a stream, which would otherwise keep reconnecting. */
const STREAM = { ...ORG, maxRetries: 0, onEvent: () => {} };

/** What a method requests, or the URL it returns, when it is called with these arguments. */
type Routes = {
  [Method in keyof DispatchApiClient]: [
    route: string,
    ...args: Parameters<DispatchApiClient[Method]>,
  ];
};

/** Every method of the client. One that is missing here, or that no longer exists, is a type error. */
const ROUTES = {
  getHealth: ["GET /healthz"],
  getMeta: ["GET /api/v1/meta"],

  // Sign-in and tokens
  getAuthMe: ["GET /api/v1/auth/me"],
  getCsrfToken: ["GET /api/v1/auth/csrf"],
  logout: ["POST /api/v1/auth/logout"],
  startDesktopLogin: ["POST /api/v1/auth/desktop/start"],
  exchangeDesktopCode: ["POST /api/v1/auth/desktop/exchange", BODY],
  issueWorkerToken: ["POST /api/v1/auth/worker-tokens", BODY],
  revokeWorkerToken: ["POST /api/v1/auth/worker-tokens/tok_1/revoke", "tok_1"],
  getWorkerMe: ["GET /api/v1/worker/me"],

  // Dashboard, tickets, and search
  getDashboard: ["GET /api/v1/dashboard?org_id=org_1", "org_1"],
  listTickets: ["GET /api/v1/tickets?org_id=org_1", { org_id: "org_1" }],
  createTicket: ["POST /api/v1/tickets", BODY],
  getTicketDetail: ["GET /api/v1/tickets/tkt_1?org_id=org_1", "tkt_1", "org_1"],
  updateTicket: ["PATCH /api/v1/tickets/tkt_1?org_id=org_1", "tkt_1", BODY, ORG],
  transitionTicketStage: [
    "POST /api/v1/tickets/tkt_1/stage?org_id=org_1",
    "tkt_1",
    BODY,
    ORG,
  ],
  stopTicket: [
    "POST /api/v1/tickets/tkt_1/stop?org_id=org_1",
    "tkt_1",
    BODY,
    ORG,
  ],
  resumeTicket: [
    "DELETE /api/v1/tickets/tkt_1/stop?org_id=org_1",
    "tkt_1",
    ORG,
  ],
  searchWorkspace: [
    "GET /api/v1/search?org_id=org_1&q=login",
    { org_id: "org_1", q: "login" },
  ],
  listSavedViews: ["GET /api/v1/saved-views?org_id=org_1", "org_1"],
  createSavedView: ["POST /api/v1/saved-views", BODY],
  deleteSavedView: [
    "DELETE /api/v1/saved-views/view_1?org_id=org_1",
    "view_1",
    ORG,
  ],

  // Decision Inbox and questions
  listInbox: ["GET /api/v1/inbox?org_id=org_1", { org_id: "org_1" }],
  resolveInboxCard: [
    "POST /api/v1/inbox/card_1/resolve?org_id=org_1",
    "card_1",
    BODY,
    ORG,
  ],
  answerQuestion: [
    "POST /api/v1/questions/q_1/answer?org_id=org_1",
    "q_1",
    BODY,
    ORG,
  ],
  dismissQuestion: [
    "POST /api/v1/questions/q_1/dismiss?org_id=org_1",
    "q_1",
    ORG,
  ],

  // Agents and teams
  listAgentsAndTeams: ["GET /api/v1/agents?org_id=org_1", "org_1"],
  createAgent: ["POST /api/v1/agents", BODY],
  updateAgentConfig: [
    "PATCH /api/v1/agents/agent_1?org_id=org_1",
    "agent_1",
    BODY,
    ORG,
  ],
  updateTeam: ["PATCH /api/v1/teams/team_1?org_id=org_1", "team_1", BODY, ORG],
  rotateAgentToken: [
    "POST /api/v1/agents/agent_1/tokens/rotate?org_id=org_1",
    "agent_1",
    BODY,
    ORG,
  ],
  createRosterRequest: ["POST /api/v1/agents/roster-requests", BODY],

  // Projects and routines
  listProjects: ["GET /api/v1/projects?org_id=org_1", { org_id: "org_1" }],
  createProject: ["POST /api/v1/projects", BODY],
  stopProject: [
    "POST /api/v1/projects/proj_1/stop?org_id=org_1",
    "proj_1",
    BODY,
    ORG,
  ],
  resumeProject: [
    "DELETE /api/v1/projects/proj_1/stop?org_id=org_1",
    "proj_1",
    ORG,
  ],
  listRoutines: ["GET /api/v1/routines?org_id=org_1", "org_1"],
  createRoutine: ["POST /api/v1/routines", BODY],
  updateRoutine: [
    "PATCH /api/v1/routines/routine_1?org_id=org_1",
    "routine_1",
    BODY,
    ORG,
  ],

  // Products and settings
  listProducts: ["GET /api/v1/products?org_id=org_1", "org_1"],
  createProduct: ["POST /api/v1/products", BODY],
  updateProduct: [
    "PATCH /api/v1/products/prod_1?org_id=org_1",
    "prod_1",
    BODY,
    ORG,
  ],
  updateProductPolicy: [
    "PATCH /api/v1/products/prod_1/policy?org_id=org_1",
    "prod_1",
    BODY,
    ORG,
  ],
  getSettings: ["GET /api/v1/settings?org_id=org_1", "org_1"],
  updateLinearMappings: [
    "PATCH /api/v1/settings/linear-mappings/team_1?org_id=org_1",
    "team_1",
    BODY,
    ORG,
  ],
  getModelPolicy: ["GET /api/v1/settings/model-policy?org_id=org_1", "org_1"],
  updateModelPolicy: [
    "PUT /api/v1/settings/model-policy?org_id=org_1",
    BODY,
    ORG,
  ],

  // Runtime providers
  listProviders: ["GET /api/v1/providers?org_id=org_1", "org_1"],
  updateProvider: [
    "PUT /api/v1/providers/codex?org_id=org_1",
    "codex",
    BODY,
    ORG,
  ],
  startProviderAuth: [
    "POST /api/v1/providers/codex/auth/start?org_id=org_1",
    "codex",
    ORG,
  ],
  getProviderAuthStatus: [
    "GET /api/v1/providers/codex/auth/status?org_id=org_1",
    "codex",
    "org_1",
  ],
  submitProviderAuthCode: [
    "POST /api/v1/providers/codex/auth/submit-code?org_id=org_1",
    "codex",
    BODY,
    ORG,
  ],
  cancelProviderAuth: [
    "POST /api/v1/providers/codex/auth/cancel?org_id=org_1&session_id=auth_1",
    "codex",
    { ...ORG, sessionId: "auth_1" },
  ],
  testProvider: [
    "POST /api/v1/providers/codex/test?org_id=org_1",
    "codex",
    ORG,
  ],
  deleteProviderCredentials: [
    "DELETE /api/v1/providers/codex/credentials?org_id=org_1",
    "codex",
    ORG,
  ],

  // Linked hosts
  listHosts: ["GET /api/v1/hosts?org_id=org_1", "org_1"],
  createHostPairingToken: [
    "POST /api/v1/hosts/pairing-tokens?org_id=org_1",
    BODY,
    ORG,
  ],
  updateHost: ["PATCH /api/v1/hosts/host_1?org_id=org_1", "host_1", BODY, ORG],
  renameHost: ["PATCH /api/v1/hosts/host_1?org_id=org_1", "host_1", BODY, ORG],
  unlinkHost: ["DELETE /api/v1/hosts/host_1?org_id=org_1", "host_1", ORG],

  // Sign-in and models of one agent
  getAgentAuth: [
    "GET /api/v1/agents/agent_1/auth?org_id=org_1",
    "agent_1",
    "org_1",
  ],
  updateAgentAuth: [
    "PUT /api/v1/agents/agent_1/auth?org_id=org_1",
    "agent_1",
    BODY,
    ORG,
  ],
  startAgentAuth: [
    "POST /api/v1/agents/agent_1/auth/start?org_id=org_1",
    "agent_1",
    ORG,
  ],
  getAgentAuthStatus: [
    "GET /api/v1/agents/agent_1/auth/status?org_id=org_1",
    "agent_1",
    "org_1",
  ],
  submitAgentAuthCode: [
    "POST /api/v1/agents/agent_1/auth/submit-code?org_id=org_1",
    "agent_1",
    BODY,
    ORG,
  ],
  cancelAgentAuth: [
    "POST /api/v1/agents/agent_1/auth/cancel?org_id=org_1&session_id=auth_1",
    "agent_1",
    { ...ORG, sessionId: "auth_1" },
  ],
  testAgentAuth: [
    "POST /api/v1/agents/agent_1/auth/test?org_id=org_1",
    "agent_1",
    ORG,
  ],
  signOutAgentAuth: [
    "DELETE /api/v1/agents/agent_1/auth?org_id=org_1",
    "agent_1",
    ORG,
  ],
  listAgentModels: [
    "GET /api/v1/agents/agent_1/models?org_id=org_1",
    "agent_1",
    "org_1",
  ],

  // Chat
  sendAiChat: ["POST /api/v1/ai/chat", BODY],
  listChatSessions: [
    "GET /api/v1/chat/sessions?org_id=org_1",
    { org_id: "org_1" },
  ],
  createChatSession: ["POST /api/v1/chat/sessions", BODY],
  getChatSession: [
    "GET /api/v1/chat/sessions/chat_1?org_id=org_1",
    "chat_1",
    "org_1",
  ],
  updateChatSession: [
    "PATCH /api/v1/chat/sessions/chat_1?org_id=org_1",
    "chat_1",
    BODY,
    ORG,
  ],
  postChatMessage: [
    "POST /api/v1/chat/sessions/chat_1/messages?org_id=org_1",
    "chat_1",
    BODY,
    ORG,
  ],
  listChatProviders: ["GET /api/v1/chat/providers?org_id=org_1", "org_1"],
  listChatSkills: [
    "GET /api/v1/chat/skills?org_id=org_1&session_id=chat_1",
    { ...ORG, sessionId: "chat_1" },
  ],
  compactChatSession: [
    "POST /api/v1/chat/sessions/chat_1/compact?org_id=org_1",
    "chat_1",
    ORG,
  ],
  createChatTurn: [
    "POST /api/v1/chat/sessions/chat_1/turns?org_id=org_1",
    "chat_1",
    BODY,
    ORG,
  ],
  listChatTurns: [
    "GET /api/v1/chat/sessions/chat_1/turns?org_id=org_1",
    "chat_1",
    "org_1",
  ],
  interruptChatTurn: [
    "POST /api/v1/chat/sessions/chat_1/turns/turn_1/interrupt?org_id=org_1",
    "chat_1",
    "turn_1",
    BODY,
    ORG,
  ],
  steerChatTurn: [
    "POST /api/v1/chat/sessions/chat_1/turns/turn_1/steer?org_id=org_1",
    "chat_1",
    "turn_1",
    BODY,
    ORG,
  ],
  listChatEvents: [
    "GET /api/v1/chat/sessions/chat_1/events?org_id=org_1",
    "chat_1",
    ORG,
  ],
  markChatSessionRead: [
    "POST /api/v1/chat/sessions/chat_1/read?org_id=org_1",
    "chat_1",
    BODY,
    ORG,
  ],
  getChatTurnDiff: [
    "GET /api/v1/chat/sessions/chat_1/turns/turn_1/diff?org_id=org_1",
    "chat_1",
    "turn_1",
    "org_1",
  ],
  rollbackChatCheckpoint: [
    "POST /api/v1/chat/sessions/chat_1/checkpoints/turn_1/rollback?org_id=org_1",
    "chat_1",
    "turn_1",
    ORG,
  ],
  resolveChatApproval: [
    "POST /api/v1/chat/sessions/chat_1/approvals/card_1/resolve?org_id=org_1",
    "chat_1",
    "card_1",
    BODY,
    ORG,
  ],

  // Comms rooms
  listCommsRooms: ["GET /api/v1/comms/rooms?org_id=org_1", "org_1"],
  createCommsRoom: ["POST /api/v1/comms/rooms", BODY],
  getCommsRoomDetail: [
    "GET /api/v1/comms/rooms/room_1?org_id=org_1",
    "room_1",
    "org_1",
  ],
  postCommsRoomMessage: [
    "POST /api/v1/comms/rooms/room_1/messages?org_id=org_1",
    "room_1",
    BODY,
    ORG,
  ],
  pauseCommsRoom: [
    "POST /api/v1/comms/rooms/room_1/pause?org_id=org_1",
    "room_1",
    ORG,
  ],
  continueCommsRoom: [
    "POST /api/v1/comms/rooms/room_1/continue?org_id=org_1",
    "room_1",
    ORG,
  ],
  closeCommsRoom: [
    "POST /api/v1/comms/rooms/room_1/close?org_id=org_1",
    "room_1",
    ORG,
  ],
  resolveCommsRoomApproval: [
    "POST /api/v1/comms/rooms/room_1/approvals/card_1/resolve?org_id=org_1",
    "room_1",
    "card_1",
    BODY,
    ORG,
  ],
  inviteCommsRoomParticipant: [
    "POST /api/v1/comms/rooms/room_1/participants?org_id=org_1",
    "room_1",
    BODY,
    ORG,
  ],

  // Streams, and the URLs of streams
  openChatSessionStream: [
    "GET /api/v1/chat/sessions/chat_1/stream?org_id=org_1&since_seq=7",
    "chat_1",
    { ...STREAM, sinceSeq: 7 },
  ],
  openGlobalChatStream: ["GET /api/v1/chat/stream?org_id=org_1", STREAM],
  openCommsEventsStream: ["GET /api/v1/comms/events/stream?org_id=org_1", STREAM],
  chatSessionStreamUrl: [
    "https://dispatch.example.test/api/v1/chat/sessions/chat_1/stream?org_id=org_1&since_seq=7",
    "chat_1",
    { ...ORG, sinceSeq: 7 },
  ],
  chatSessionWsUrl: [
    "wss://dispatch.example.test/api/v1/chat/sessions/chat_1/ws?org_id=org_1&since_seq=7",
    "chat_1",
    { ...ORG, sinceSeq: 7 },
  ],
  orgChatStreamUrl: [
    "https://dispatch.example.test/api/v1/chat/stream?org_id=org_1",
    "org_1",
  ],
  commsEventsStreamUrl: [
    "https://dispatch.example.test/api/v1/comms/events/stream?org_id=org_1",
    "org_1",
  ],
} satisfies Routes;

/** Calls one method, and returns the URL it built or else the requests it sent. */
async function routesOf(method: string, args: unknown[]): Promise<string[]> {
  const requests: string[] = [];
  const client = createApiClient({
    baseUrl: BASE_URL,
    // With a bearer token, a mutation does not have to fetch a CSRF token first.
    getBearerToken: () => "token-1",
    fetchImpl: async (input, init) => {
      requests.push(`${init?.method} ${String(input).slice(BASE_URL.length)}`);
      return new Response("{}", {
        headers: { "Content-Type": "application/json" },
      });
    },
  }) as unknown as Record<
    string,
    (...args: unknown[]) => string | ChatStreamSubscription | Promise<unknown>
  >;

  const result = client[method]!(...args);
  if (typeof result === "string") return [result];
  if ("close" in result) {
    try {
      await vi.waitFor(() => expect(requests).not.toEqual([]));
    } finally {
      result.close();
    }
  } else {
    await result;
  }
  return requests;
}

describe("client routes", () => {
  it.each(
    Object.entries(ROUTES).map(
      ([method, [route, ...args]]) => [method, route, args] as const,
    ),
  )("%s: %s", async (method, route, args) => {
    expect(await routesOf(method, args)).toEqual([route]);
  });
});
