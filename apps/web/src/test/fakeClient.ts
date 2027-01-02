import { act, cleanup } from "@testing-library/react";
import { afterEach, vi, type Mock } from "vitest";
import {
  ApiError,
  type ChatStreamState,
  type CommsEventsStreamOptions,
  type DispatchApiClient,
  type GlobalChatStreamOptions,
} from "../api/client";
import {
  ALL_RUNTIMES,
  BOARD_COLUMNS,
  type AgentChatSessionSummary,
  type AgentHarnessAuthItem,
  type AgentModelsResponse,
  type ApiMetaResponse,
  type AttentionItem,
  type CommsRoomSummary,
  type CommsStreamEvent,
  type DashboardAttentionSummary,
  type DashboardProjectSummary,
  type DashboardResponse,
  type HostItem,
  type InboxCardItem,
  type ModelPolicyResponse,
  type OrgChatStreamEvent,
  type OwnerAgentDetail,
  type OwnerAgentSummary,
  type OwnerProductDetail,
  type OwnerProductSummary,
  type OwnerProjectDetail,
  type OwnerRoutineItem,
  type OwnerSettingsResponse,
  type OwnerTeamItem,
  type OwnerTicketDetailResponse,
  type OwnerTicketSummary,
  type SavedViewItem,
} from "../types";

export const ORG_ID = "org_demo";
export const NOW = "2026-12-27T18:00:00Z";

// --- Fake client -----------------------------------------------------------

/** Every `DispatchApiClient` method as a typed mock. */
export type FakeApiClient = {
  [Method in keyof DispatchApiClient]: Mock<DispatchApiClient[Method]>;
};

/**
 * Every method of `DispatchApiClient`, by name. A method missing here, or one the client no longer
 * has, is a type error, and `fakeClient.test.ts` compares the list with the real client.
 */
const CLIENT_METHODS = {
  getHealth: true,
  getMeta: true,
  getAuthMe: true,
  getCsrfToken: true,
  logout: true,
  startDesktopLogin: true,
  exchangeDesktopCode: true,
  issueWorkerToken: true,
  revokeWorkerToken: true,
  getWorkerMe: true,
  getDashboard: true,
  listTickets: true,
  createTicket: true,
  getTicketDetail: true,
  updateTicket: true,
  transitionTicketStage: true,
  stopTicket: true,
  resumeTicket: true,
  searchWorkspace: true,
  listSavedViews: true,
  createSavedView: true,
  deleteSavedView: true,
  listInbox: true,
  resolveInboxCard: true,
  listAgentsAndTeams: true,
  createAgent: true,
  updateAgentConfig: true,
  updateTeam: true,
  rotateAgentToken: true,
  createRosterRequest: true,
  listProjects: true,
  createProject: true,
  stopProject: true,
  resumeProject: true,
  listRoutines: true,
  createRoutine: true,
  updateRoutine: true,
  listProducts: true,
  createProduct: true,
  updateProduct: true,
  updateProductPolicy: true,
  getSettings: true,
  updateLinearMappings: true,
  listProviders: true,
  updateProvider: true,
  startProviderAuth: true,
  getProviderAuthStatus: true,
  submitProviderAuthCode: true,
  cancelProviderAuth: true,
  testProvider: true,
  deleteProviderCredentials: true,
  listHosts: true,
  createHostPairingToken: true,
  updateHost: true,
  renameHost: true,
  unlinkHost: true,
  getAgentAuth: true,
  updateAgentAuth: true,
  startAgentAuth: true,
  getAgentAuthStatus: true,
  submitAgentAuthCode: true,
  cancelAgentAuth: true,
  testAgentAuth: true,
  signOutAgentAuth: true,
  listAgentModels: true,
  getModelPolicy: true,
  updateModelPolicy: true,
  sendAiChat: true,
  listChatSessions: true,
  createChatSession: true,
  getChatSession: true,
  updateChatSession: true,
  postChatMessage: true,
  listChatProviders: true,
  listChatSkills: true,
  compactChatSession: true,
  createChatTurn: true,
  listChatTurns: true,
  interruptChatTurn: true,
  steerChatTurn: true,
  listChatEvents: true,
  markChatSessionRead: true,
  getChatTurnDiff: true,
  rollbackChatCheckpoint: true,
  resolveChatApproval: true,
  chatSessionStreamUrl: true,
  chatSessionWsUrl: true,
  orgChatStreamUrl: true,
  openChatSessionStream: true,
  openGlobalChatStream: true,
  listCommsRooms: true,
  createCommsRoom: true,
  getCommsRoomDetail: true,
  postCommsRoomMessage: true,
  pauseCommsRoom: true,
  continueCommsRoom: true,
  closeCommsRoom: true,
  resolveCommsRoomApproval: true,
  answerQuestion: true,
  dismissQuestion: true,
  inviteCommsRoomParticipant: true,
  commsEventsStreamUrl: true,
  openCommsEventsStream: true,
} satisfies Record<keyof DispatchApiClient, true>;

const unstubbedCalls: string[] = [];

/** Returns the unstubbed methods called so far, and forgets them. */
export function takeUnstubbedCalls(): string[] {
  return unstubbedCalls.splice(0);
}

/** Unmounts what the test rendered, then throws if any unstubbed method was called. */
export function assertNoUnstubbedCalls(): void {
  // Hooks run last-registered first, so the unmount in `setup.ts` has not happened yet. A call made
  // while unmounting would otherwise be blamed on the next test.
  cleanup();
  const methods = [...new Set(takeUnstubbedCalls())];
  if (methods.length > 0) {
    throw new Error(`Unstubbed ApiClient method: ${methods.join(", ")}`);
  }
}

// React Query catches what a query throws and the page shows it as an outage, so an
// unstubbed call has to fail the test here too.
afterEach(assertNoUnstubbedCalls);

/** A client whose methods all throw, apart from those given. */
export function createFakeClient(
  stubs: Partial<DispatchApiClient> = {},
): FakeApiClient {
  const unstubbed = (method: string) => () => {
    unstubbedCalls.push(method);
    throw new Error(`Unstubbed ApiClient method: ${method}`);
  };
  return Object.fromEntries(
    (Object.keys(CLIENT_METHODS) as (keyof DispatchApiClient)[]).map(
      (method) => [
        method,
        vi.fn((stubs[method] as Mock | undefined) ?? unstubbed(method)),
      ],
    ),
  ) as unknown as FakeApiClient;
}

export function apiError(
  status: number,
  message: string,
  code = "test_error",
): ApiError {
  return new ApiError(status, code, message);
}

// --- Deferred answers and streams ------------------------------------------

export interface Deferred<T> {
  promise: Promise<T>;
  resolve: (value: T) => void;
  reject: (error: unknown) => void;
}

/** A promise the test settles when it chooses to. */
export function createDeferred<T>(): Deferred<T> {
  let resolve!: Deferred<T>["resolve"];
  let reject!: Deferred<T>["reject"];
  const promise = new Promise<T>((onResolve, onReject) => {
    resolve = onResolve;
    reject = onReject;
  });
  return { promise, resolve, reject };
}

interface StreamOptions<Event> {
  onEvent: (event: Event) => void;
  onStateChange?: (state: ChatStreamState) => void;
}

export interface StreamController<Event, Options extends StreamOptions<Event>> {
  /** Stub for the matching `open*Stream` client method. */
  open: (options: Options) => { close: () => void };
  /** Options of every connection opened, oldest first. */
  connections: Options[];
  /** How many connections are open now. */
  openCount: () => number;
  /** Delivers events, in order, over the latest connection. */
  emit: (...events: Event[]) => void;
  setState: (...states: ChatStreamState[]) => void;
}

/** Drives a client event stream by hand. */
export function createStreamController<
  Event,
  Options extends StreamOptions<Event>,
>(): StreamController<Event, Options> {
  const connections: Options[] = [];
  const live = new Set<Options>();
  const latest = () => {
    const options = connections.at(-1);
    if (!options) throw new Error("No stream has been opened yet.");
    return options;
  };
  return {
    connections,
    openCount: () => live.size,
    open(options) {
      connections.push(options);
      live.add(options);
      return { close: () => void live.delete(options) };
    },
    emit(...events) {
      act(() => {
        for (const event of events) latest().onEvent(event);
      });
    },
    setState(...states) {
      act(() => {
        for (const state of states) latest().onStateChange?.(state);
      });
    },
  };
}

export interface SseByteStream {
  response: Response;
  /** Sends one network chunk. */
  push: (chunk: string | Uint8Array) => void;
  /** Ends the response, as a server closing the connection would. */
  end: () => void;
}

/** A `text/event-stream` response whose bytes the test sends. */
export function createSseByteStream(): SseByteStream {
  const encoder = new TextEncoder();
  let controller!: ReadableStreamDefaultController<Uint8Array>;
  const body = new ReadableStream<Uint8Array>({
    start(streamController) {
      controller = streamController;
    },
  });
  return {
    response: new Response(body, {
      headers: { "Content-Type": "text/event-stream" },
    }),
    push: (chunk) =>
      controller.enqueue(
        typeof chunk === "string" ? encoder.encode(chunk) : chunk,
      ),
    end: () => controller.close(),
  };
}

// --- Seed builders ---------------------------------------------------------

const EXECUTION_GUARDRAILS = {
  stall_timeout_secs: 900,
  soft_checkpoint_secs: 3_600,
  hard_ceiling_secs: 14_400,
};
const PROJECT_GUARDRAILS = {
  max_active_secs: 14_400,
  max_attempts: 5,
  max_review_rounds: 3,
};

export function makeProduct(
  overrides: Partial<OwnerProductDetail> = {},
): OwnerProductDetail {
  return {
    product_id: "prod_core",
    org_id: ORG_ID,
    name: "Core Platform",
    slug: "core-platform",
    description: "The main product.",
    status: "active",
    allowed_repositories: ["acme/core"],
    auto_merge_repositories: [],
    allowed_environments: [{ name: "staging", tier: "staging" }],
    allowed_actions: ["read_repo", "run_tests"],
    execution_guardrails: EXECUTION_GUARDRAILS,
    project_guardrails: PROJECT_GUARDRAILS,
    project_count: 1,
    active_project_count: 1,
    ticket_count: 1,
    in_progress_tickets: 0,
    blocked_tickets: 0,
    done_tickets: 0,
    routine_count: 0,
    created_at: NOW,
    updated_at: NOW,
    ...overrides,
  };
}

export function toProductSummary(
  product: OwnerProductDetail,
): OwnerProductSummary {
  return {
    product_id: product.product_id,
    name: product.name,
    slug: product.slug,
    description: product.description,
    status: product.status,
    allowed_repositories: product.allowed_repositories,
    execution_guardrails: product.execution_guardrails,
    project_guardrails: product.project_guardrails,
    project_count: product.project_count,
    ticket_count: product.ticket_count,
  };
}

export function makeProject(
  overrides: Partial<OwnerProjectDetail> = {},
): OwnerProjectDetail {
  return {
    id: "proj_launch",
    org_id: ORG_ID,
    product_id: "prod_core",
    product_name: "Core Platform",
    title: "Launch",
    description: "Ship the first release.",
    status: "active",
    stopped: false,
    scope: {
      allowed_repositories: ["acme/core"],
      allowed_environments: [],
      allowed_actions: ["read_repo"],
      inherited_from_product: false,
    },
    guardrails: PROJECT_GUARDRAILS,
    guardrail_status: { status: "within_allowance" },
    usage: { active_secs: 0, attempts: 0, review_rounds: 0 },
    total_tickets: 1,
    in_progress_tickets: 0,
    blocked_tickets: 0,
    done_tickets: 0,
    created_at: NOW,
    updated_at: NOW,
    ...overrides,
  };
}

export function toProjectSummary(
  project: OwnerProjectDetail,
): DashboardProjectSummary {
  const { org_id, scope, stop_reason, created_at, ...summary } = project;
  void [org_id, scope, stop_reason, created_at];
  return summary;
}

export function makeTeam(overrides: Partial<OwnerTeamItem> = {}): OwnerTeamItem {
  return {
    id: "team_core",
    org_id: ORG_ID,
    name: "Core",
    key: "CORE",
    agent_count: 1,
    ...overrides,
  };
}

export function makeAgent(
  overrides: Partial<OwnerAgentDetail> = {},
): OwnerAgentDetail {
  return {
    id: "agent_ada",
    org_id: ORG_ID,
    team_id: "team_core",
    team_name: "Core",
    name: "Ada Builder",
    role: "Engineer",
    runtime: "codex",
    host_id: "host_local",
    host_name: "Local Host",
    host_kind: "local",
    host_status: "online",
    harness_auth_status: "connected",
    chat_autonomy_mode: "approval_required",
    direct_report_ids: [],
    status: "active",
    presence: "idle",
    credential_grants: [],
    execution_permissions: [],
    tokens: [],
    ...overrides,
  };
}

export function toAgentSummary(agent: OwnerAgentDetail): OwnerAgentSummary {
  return {
    id: agent.id,
    name: agent.name,
    role: agent.role,
    runtime: agent.runtime,
    status: agent.status,
    presence: agent.presence,
    chat_autonomy_mode: agent.chat_autonomy_mode,
  };
}

/** What `getAgentAuth` reports for an agent. */
export function makeAgentAuth(
  agent: OwnerAgentDetail,
  overrides: Partial<AgentHarnessAuthItem> = {},
): AgentHarnessAuthItem {
  return {
    agent_id: agent.id,
    org_id: agent.org_id,
    host_id: agent.host_id ?? "host_local",
    host_name: agent.host_name ?? "Local Host",
    host_kind: agent.host_kind ?? "local",
    host_status: agent.host_status ?? "online",
    runtime_kind: agent.runtime,
    display_name: agent.runtime === "cursor_cloud" ? "Cursor" : agent.runtime,
    status: agent.harness_auth_status ?? "auth_required",
    mode: agent.runtime === "codex" ? "managed_local" : "local_acp",
    available_modes: [
      agent.runtime === "codex" ? "managed_local" : "local_acp",
    ],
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
    ...overrides,
  };
}

/** What `listAgentModels` reports for an agent. */
export function makeAgentModels(
  agent: OwnerAgentDetail,
  overrides: Partial<AgentModelsResponse> = {},
): AgentModelsResponse {
  return {
    agent_id: agent.id,
    host_id: agent.host_id ?? "host_local",
    host_name: agent.host_name ?? "Local Host",
    host_status: agent.host_status ?? "online",
    runtime_kind: agent.runtime,
    status: "ok",
    allowlist_active: false,
    models: [],
    ...overrides,
  };
}

export function makeHost(overrides: Partial<HostItem> = {}): HostItem {
  return {
    id: "host_local",
    org_id: ORG_ID,
    name: "Local Host",
    kind: "local",
    connection_status: "online",
    installed_runtimes: { codex: true, antigravity: true, cursor_cloud: true },
    assigned_agent_count: 1,
    active_runs: 0,
    queued_runs: 0,
    ...overrides,
  };
}

export function makeTicket(
  overrides: Partial<OwnerTicketSummary> = {},
): OwnerTicketSummary {
  return {
    id: "tkt_export",
    org_id: ORG_ID,
    product_id: "prod_core",
    product_name: "Core Platform",
    project_id: "proj_launch",
    project_title: "Launch",
    title: "Build the export job",
    description: "Write a nightly export.",
    kind: "code",
    stage: "ready",
    stopped: false,
    pending_question_count: 0,
    child_ticket_count: 0,
    created_at: NOW,
    updated_at: NOW,
    ...overrides,
  };
}

export function makeTicketDetail(
  ticket: OwnerTicketSummary,
  overrides: Partial<OwnerTicketDetailResponse> = {},
): OwnerTicketDetailResponse {
  return {
    ticket,
    executions: [],
    review_gates: [],
    pending_questions: [],
    stop_controls: [],
    child_tickets: [],
    ...overrides,
  };
}

export function makeInboxCard(
  overrides: Partial<InboxCardItem> = {},
): InboxCardItem {
  return {
    id: "card_origin",
    org_id: ORG_ID,
    product_id: "prod_core",
    product_name: "Core Platform",
    title: "Approve the callback origin",
    kind: "clarification_question",
    status: "pending",
    why_you: "Only the owner can add an origin.",
    recommendation: "Approve it.",
    evidence: [],
    impact: "Unblocks sign-in.",
    after_your_answer: "The ticket returns to Ready.",
    options: [],
    is_unknown_outcome_hold: false,
    created_at: NOW,
    ...overrides,
  };
}

export function makeChatSession(
  overrides: Partial<AgentChatSessionSummary> = {},
): AgentChatSessionSummary {
  return {
    id: "chat_rollout",
    org_id: ORG_ID,
    agent_id: "agent_ada",
    agent_name: "Ada Builder",
    agent_role: "Engineer",
    agent_runtime_kind: "codex",
    agent_status: "active",
    agent_chat_autonomy_mode: "approval_required",
    effective_autonomy_mode: "approval_required",
    scope_kind: "workspace",
    title: "Plan the rollout",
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
    ...overrides,
  };
}

export function makeCommsRoom(
  overrides: Partial<CommsRoomSummary> = {},
): CommsRoomSummary {
  return {
    id: "room_sync",
    org_id: ORG_ID,
    title: "Release sync",
    topic: "",
    kind: "intra_team",
    status: "active",
    created_by_owner: true,
    participants: [],
    message_count: 0,
    turn_count: 0,
    turn_limit: 20,
    active_turn_count: 0,
    created_at: NOW,
    updated_at: NOW,
    ...overrides,
  };
}

export function makeRoutine(
  overrides: Partial<OwnerRoutineItem> = {},
): OwnerRoutineItem {
  return {
    id: "routine_audit",
    org_id: ORG_ID,
    product_id: "prod_core",
    product_name: "Core Platform",
    name: "Dependency audit",
    schedule_cron: "0 9 * * 1-5",
    prompt_template: "Audit the dependencies.",
    enabled: true,
    created_at: NOW,
    updated_at: NOW,
    ...overrides,
  };
}

export function makeAttentionItem(
  overrides: Partial<AttentionItem> & Pick<AttentionItem, "id" | "kind">,
): AttentionItem {
  return {
    severity: "medium",
    title: "Needs the owner",
    summary: "",
    ...overrides,
  };
}

export function makeSettings(
  overrides: Partial<OwnerSettingsResponse> = {},
): OwnerSettingsResponse {
  return {
    org_id: ORG_ID,
    org_name: "Example Workspace",
    linear_team_mappings: [],
    oidc: {
      configured: true,
      issuer_configured: true,
      desktop_redirect_configured: false,
      allowed_web_origins: ["https://app.example.com"],
    },
    guardrail_defaults: {
      execution_guardrails: EXECUTION_GUARDRAILS,
      project_guardrails: PROJECT_GUARDRAILS,
      log_retention_days: 30,
      object_store_backend: "memory",
    },
    writing_pipeline: {
      enabled: false,
      configured: false,
      fallback_tag: "fallback",
      stages: [],
    },
    ...overrides,
  };
}

function makeMeta(): ApiMetaResponse {
  return {
    service: "dispatch-server",
    version: "0.1.0",
    stages: BOARD_COLUMNS.map((column) => column.id),
    runtimes: [...ALL_RUNTIMES],
    object_store_backend: "memory",
    oidc_configured: true,
    log_retention_days: 30,
    execution_guardrails: EXECUTION_GUARDRAILS,
    project_guardrails: PROJECT_GUARDRAILS,
  };
}

export function makeChatEvent(
  overrides: Partial<OrgChatStreamEvent> & Pick<OrgChatStreamEvent, "kind">,
): OrgChatStreamEvent {
  return {
    org_id: ORG_ID,
    session_id: "chat_rollout",
    latest_event_seq: 1,
    last_read_seq: 1,
    needs_attention: false,
    timestamp: NOW,
    ...overrides,
  };
}

export function makeCommsEvent(
  overrides: Partial<CommsStreamEvent> & Pick<CommsStreamEvent, "event_type">,
): CommsStreamEvent {
  return {
    org_id: ORG_ID,
    room_id: "room_sync",
    payload_json: {},
    created_at: NOW,
    ...overrides,
  };
}

/** The snapshot event the server sends for a room. */
export function makeRoomSnapshot(
  room: Partial<CommsRoomSummary> = {},
): CommsStreamEvent {
  const full = makeCommsRoom(room);
  return makeCommsEvent({
    event_type: "room_snapshot",
    room_id: full.id,
    payload_json: { room: full },
  });
}

// --- Seeded workspace ------------------------------------------------------

/** What the fake server holds. Replace an entry to change what it reports next. */
export interface WorkspaceState {
  orgName: string;
  attention: Partial<DashboardAttentionSummary>;
  products: OwnerProductDetail[];
  projects: OwnerProjectDetail[];
  teams: OwnerTeamItem[];
  agents: OwnerAgentDetail[];
  hosts: HostItem[];
  tickets: OwnerTicketSummary[];
  /** Detail sections by ticket ID. */
  ticketDetails: Record<string, Partial<OwnerTicketDetailResponse>>;
  savedViews: SavedViewItem[];
  inboxCards: InboxCardItem[];
  chatSessions: AgentChatSessionSummary[];
  commsRooms: CommsRoomSummary[];
  routines: OwnerRoutineItem[];
  settings: OwnerSettingsResponse;
  modelPolicies: ModelPolicyResponse["policies"];
}

export interface FakeWorkspace {
  client: FakeApiClient;
  state: WorkspaceState;
  chatStream: StreamController<OrgChatStreamEvent, GlobalChatStreamOptions>;
  commsStream: StreamController<CommsStreamEvent, CommsEventsStreamOptions>;
}

function buildDashboard(state: WorkspaceState): DashboardResponse {
  const withPresence = (presence: OwnerAgentDetail["presence"]) =>
    state.agents.filter((agent) => agent.presence === presence).length;
  const offline = withPresence("offline");
  return {
    org_id: ORG_ID,
    org_name: state.orgName,
    attention: {
      pending_decisions: 0,
      pending_questions: 0,
      blocked_tickets: 0,
      active_holds: 0,
      stopped_tickets: 0,
      stopped_projects: 0,
      total_attention_count: state.attention.items?.length ?? 0,
      items: [],
      ...state.attention,
    },
    agent_pulse: {
      total_agents: state.agents.length,
      online: state.agents.length - offline,
      busy: withPresence("busy"),
      idle: withPresence("idle"),
      offline,
      by_runtime: [],
      active_executions: [],
      active_activities: [],
    },
    active_projects: state.projects
      .filter((project) => project.status === "active")
      .map(toProjectSummary),
    products: state.products.map(toProductSummary),
    agents: state.agents.map(toAgentSummary),
    stage_counts: BOARD_COLUMNS.map(({ id: stage }) => ({
      stage,
      count: state.tickets.filter((ticket) => ticket.stage === stage).length,
    })),
  };
}

/**
 * A client over a seeded workspace, answering every read the shell and its pages make.
 * Mutations stay unstubbed, so a test fails on any write it did not expect.
 */
export function createFakeWorkspace(
  seed: Partial<WorkspaceState> = {},
  stubs: Partial<DispatchApiClient> = {},
): FakeWorkspace {
  const state: WorkspaceState = {
    orgName: "Example Workspace",
    attention: {},
    products: [makeProduct()],
    projects: [makeProject()],
    teams: [makeTeam()],
    agents: [makeAgent()],
    hosts: [makeHost()],
    tickets: [makeTicket()],
    ticketDetails: {},
    savedViews: [],
    inboxCards: [],
    chatSessions: [],
    commsRooms: [],
    routines: [],
    settings: makeSettings(),
    modelPolicies: [],
    ...seed,
  };
  const chatStream: FakeWorkspace["chatStream"] = createStreamController();
  const commsStream: FakeWorkspace["commsStream"] = createStreamController();
  const findAgent = (agentId: string) => {
    const agent = state.agents.find((candidate) => candidate.id === agentId);
    if (!agent) throw apiError(404, `No agent ${agentId}.`, "not_found");
    return agent;
  };
  const findChatSession = (sessionId: string) => {
    const session = state.chatSessions.find(({ id }) => id === sessionId);
    if (!session) throw apiError(404, `No chat ${sessionId}.`, "not_found");
    return session;
  };

  const client = createFakeClient({
    getMeta: async () => makeMeta(),
    getDashboard: async () => buildDashboard(state),
    listTickets: async (params = {}) => {
      const tickets = state.tickets.filter(
        (ticket) =>
          (!params.product_id || ticket.product_id === params.product_id) &&
          (!params.project_id || ticket.project_id === params.project_id) &&
          (!params.agent_id || ticket.assigned_agent_id === params.agent_id) &&
          (!params.stage || ticket.stage === params.stage) &&
          (!params.kind || ticket.kind === params.kind) &&
          (!params.blocked_only || ticket.stage === "blocked") &&
          (!params.q ||
            ticket.title.toLowerCase().includes(params.q.toLowerCase())),
      );
      return {
        org_id: ORG_ID,
        tickets,
        total: tickets.length,
        stage_counts: [],
      };
    },
    getTicketDetail: async (ticketId) => {
      const ticket = state.tickets.find(({ id }) => id === ticketId);
      if (!ticket) throw apiError(404, `No ticket ${ticketId}.`, "not_found");
      return makeTicketDetail(ticket, state.ticketDetails[ticketId]);
    },
    listSavedViews: async () => ({ org_id: ORG_ID, views: state.savedViews }),
    listInbox: async () => {
      const pending = state.inboxCards.filter(
        (card) => card.status === "pending",
      ).length;
      return {
        org_id: ORG_ID,
        cards: state.inboxCards,
        pending_count: pending,
        resolved_count: state.inboxCards.length - pending,
        total: state.inboxCards.length,
      };
    },
    listAgentsAndTeams: async () => ({
      org_id: ORG_ID,
      teams: state.teams,
      agents: state.agents,
    }),
    getAgentAuth: async (agentId) => makeAgentAuth(findAgent(agentId)),
    listAgentModels: async (agentId) => makeAgentModels(findAgent(agentId)),
    listHosts: async () => ({ org_id: ORG_ID, hosts: state.hosts }),
    listProducts: async () => ({ org_id: ORG_ID, products: state.products }),
    listProjects: async (params = {}) => ({
      org_id: ORG_ID,
      projects: state.projects.filter(
        (project) =>
          !params.product_id || project.product_id === params.product_id,
      ),
    }),
    listRoutines: async () => ({ org_id: ORG_ID, routines: state.routines }),
    getSettings: async () => state.settings,
    getModelPolicy: async () => ({
      org_id: ORG_ID,
      policies: state.modelPolicies,
    }),
    listProviders: async () => ({ org_id: ORG_ID, providers: [] }),
    listChatProviders: async () => ({ providers: [] }),
    listChatSkills: async () => ({ commands: [], skills: [] }),
    listChatSessions: async () => ({
      org_id: ORG_ID,
      sessions: state.chatSessions,
    }),
    getChatSession: async (sessionId) => ({
      session: findChatSession(sessionId),
      messages: [],
    }),
    listChatTurns: async (sessionId) => ({ session_id: sessionId, turns: [] }),
    listChatEvents: async (sessionId) => ({
      session_id: sessionId,
      latest_seq: findChatSession(sessionId).latest_event_seq ?? 0,
      events: [],
    }),
    openChatSessionStream: () => ({ close: () => {} }),
    listCommsRooms: async (params) => {
      const status = typeof params === "object" ? params.status : undefined;
      return {
        org_id: ORG_ID,
        rooms: state.commsRooms.filter(
          (room) => !status || room.status === status,
        ),
      };
    },
    openGlobalChatStream: chatStream.open,
    openCommsEventsStream: commsStream.open,
    ...stubs,
  });
  return { client, state, chatStream, commsStream };
}
