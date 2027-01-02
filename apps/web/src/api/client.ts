import type { components, paths } from "./generated/schema";

export type { components, paths };

export const CSRF_HEADER_NAME = "x-dispatch-csrf";

export type ErrorResponse = components["schemas"]["ErrorResponse"];

type JsonResponse<
  Path extends keyof paths,
  Method extends keyof paths[Path],
  Status extends number = 200,
> = paths[Path][Method] extends {
  responses: Record<Status, { content: { "application/json": infer Body } }>;
}
  ? Body
  : never;

type JsonRequestBody<
  Path extends keyof paths,
  Method extends keyof paths[Path],
> = paths[Path][Method] extends {
  requestBody: { content: { "application/json": infer Body } };
}
  ? Body
  : never;

export class ApiError extends Error {
  readonly status: number;
  readonly code: string;

  constructor(status: number, code: string, message: string) {
    super(message);
    this.name = "ApiError";
    this.status = status;
    this.code = code;
  }
}

export type TokenProvider = () =>
  | string
  | null
  | undefined
  | Promise<string | null | undefined>;

export interface ApiClientOptions {
  baseUrl?: string;
  fetchImpl?: typeof fetch;
  getBearerToken?: TokenProvider;
  getCsrfToken?: TokenProvider;
  /**
   * Credentials policy applied exclusively to cookie-authenticated owner requests
   * (`auth === "owner-cookie"` or `auth === "owner"` without a bearer token).
   * Public (`"none"`), `"worker"`, and bearer-authenticated requests always use `"omit"`.
   */
  credentials?: RequestCredentials;
}

export interface MutationRequestOptions {
  csrfToken?: string;
  signal?: AbortSignal;
}

export interface TicketListParams {
  org_id?: string;
  product_id?: string;
  project_id?: string;
  stage?: components["schemas"]["TicketStage"];
  agent_id?: string;
  kind?: components["schemas"]["TicketKind"];
  blocked_only?: boolean;
  include_completed?: boolean;
  q?: string;
}

export interface WorkspaceSearchParams {
  org_id?: string;
  q: string;
  limit?: number;
}

export interface InboxListParams {
  org_id?: string;
  status?: components["schemas"]["InboxStatusFilter"];
  kind?: components["schemas"]["OwnerDecisionCardKind"];
  product_id?: string;
  project_id?: string;
}

export interface ProjectListParams {
  org_id?: string;
  product_id?: string;
  status?: components["schemas"]["OwnerProjectStatus"];
}

export type ChatStreamState =
  | "connecting"
  | "open"
  | "reconnecting"
  | "closed"
  | "error";

export interface ChatStreamSubscription {
  close(): void;
}

export interface ChatSessionStreamOptions {
  orgId?: string;
  sinceSeq?: number;
  signal?: AbortSignal;
  initialRetryMs?: number;
  maxRetryMs?: number;
  maxRetries?: number;
  /** How long the connection may stay silent before it is replaced. */
  keepaliveTimeoutMs?: number;
  onEvent: (event: components["schemas"]["AgentChatEventItem"]) => void;
  onOpen?: () => void;
  onError?: (error: unknown) => void;
  onStateChange?: (state: ChatStreamState) => void;
}

export interface GlobalChatStreamOptions {
  orgId?: string;
  signal?: AbortSignal;
  initialRetryMs?: number;
  maxRetryMs?: number;
  maxRetries?: number;
  /** How long the connection may stay silent before it is replaced. */
  keepaliveTimeoutMs?: number;
  onEvent: (event: components["schemas"]["OrgChatStreamEvent"]) => void;
  onOpen?: () => void;
  onError?: (error: unknown) => void;
  onStateChange?: (state: ChatStreamState) => void;
}

export interface CommsRoomListParams {
  org_id?: string;
  status?: components["schemas"]["CommsRoomStatus"];
  limit?: number;
}

export interface CommsEventsStreamOptions {
  orgId?: string;
  signal?: AbortSignal;
  initialRetryMs?: number;
  maxRetryMs?: number;
  maxRetries?: number;
  /** How long the connection may stay silent before it is replaced. */
  keepaliveTimeoutMs?: number;
  onEvent: (event: components["schemas"]["CommsStreamEvent"]) => void;
  onOpen?: () => void;
  onError?: (error: unknown) => void;
  onStateChange?: (state: ChatStreamState) => void;
}

export interface ParsedSseFrame {
  event?: string;
  id?: string;
  data: string;
}

const MAX_SSE_BUFFER_CHARS = 2 * 1024 * 1024;
const SSE_STABLE_OPEN_RESET_MS = 5_000;
const SSE_MAX_RETRY_MS = 30_000;
/** Three of the keepalives the server sends every 15 seconds. */
const SSE_KEEPALIVE_TIMEOUT_MS = 45_000;
/** How long a refused stream may take to say why. */
const SSE_ERROR_BODY_TIMEOUT_MS = 2_000;
/** A device waking up fires several events. A connection this recent has answered them all. */
const SSE_WAKE_COALESCE_MS = 5_000;

/** Whether a request may succeed later as it is. Other 4xx answers are final. */
function isTransientStatus(status: number): boolean {
  return status < 400 || status >= 500 || status === 408 || status === 429;
}

/** Whether repeating a failed read may help: it got no answer, or not a final one. */
export function isTransientError(error: unknown): boolean {
  return !(error instanceof ApiError) || isTransientStatus(error.status);
}

/** The JSON body of a refusal, or `null` without one, or once `timeoutMs` or `signal` ends the wait. */
function readErrorBody(
  response: Response,
  timeoutMs: number,
  signal: AbortSignal,
): Promise<unknown> {
  return new Promise((resolve) => {
    const settle = (body: unknown) => {
      clearTimeout(timer);
      signal.removeEventListener("abort", giveUp);
      resolve(body);
    };
    const giveUp = () => settle(null);
    const timer = setTimeout(giveUp, timeoutMs);
    signal.addEventListener("abort", giveUp, { once: true });
    response.json().then(settle, giveUp);
  });
}

function isPlainJsonObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/**
 * Incremental Server-Sent Events (SSE) frame parser supporting chunked UTF-8 streams,
 * `\r\n`, `\n`, and standalone `\r` line endings, multi-line `data:` fields, `:` keepalive
 * comments, bounded buffer growth, and WHATWG-compliant EOF handling (unterminated frames
 * without a trailing blank line are discarded).
 */
export function createSseParser(onFrame: (frame: ParsedSseFrame) => void) {
  let buffer = "";
  let currentEvent: string | undefined;
  let currentId: string | undefined;
  let dataLines: string[] = [];
  let dataChars = 0;
  let droppingOversizedFrame = false;
  let droppingOversizedLine = false;
  let pendingTrailingCr = false;

  function resetFrame() {
    currentEvent = undefined;
    currentId = undefined;
    dataLines = [];
    dataChars = 0;
    droppingOversizedFrame = false;
  }

  function dispatchFrame() {
    if (droppingOversizedFrame || dataLines.length === 0) {
      resetFrame();
      return;
    }
    const frame: ParsedSseFrame = {
      event: currentEvent,
      id: currentId,
      data: dataLines.join("\n"),
    };
    resetFrame();
    onFrame(frame);
  }

  function processLine(line: string) {
    if (line === "") {
      dispatchFrame();
      return;
    }
    if (droppingOversizedFrame) {
      return;
    }
    if (line.startsWith(":")) {
      return;
    }
    const colonIdx = line.indexOf(":");
    const field = colonIdx === -1 ? line : line.slice(0, colonIdx);
    let value = colonIdx === -1 ? "" : line.slice(colonIdx + 1);
    if (value.startsWith(" ")) {
      value = value.slice(1);
    }
    if (field === "data") {
      dataChars += value.length + 1;
      if (dataChars > MAX_SSE_BUFFER_CHARS) {
        droppingOversizedFrame = true;
        dataLines = [];
        return;
      }
      dataLines.push(value);
    } else if (field === "event") {
      currentEvent = value;
    } else if (field === "id") {
      currentId = value;
    }
  }

  return {
    push(chunk: string) {
      if (!chunk) return;
      let start = 0;

      // Resolve a carry-over trailing `\r` from the previous chunk before scanning new lines.
      if (pendingTrailingCr) {
        pendingTrailingCr = false;
        if (droppingOversizedLine) {
          droppingOversizedLine = false;
          if (chunk[0] === "\n") {
            start = 1;
          }
        } else {
          const line = buffer;
          buffer = "";
          processLine(line);
          if (chunk[0] === "\n") {
            start = 1;
          }
        }
      }

      // Scan and drain complete lines directly from `chunk` so large multi-frame catch-up
      // chunks never trip the single-line buffer cap, while chunk-split oversized lines
      // discard through their true newline without prematurely emitting a blank-line reset.
      for (let i = start; i < chunk.length; i += 1) {
        const ch = chunk[i];
        if (droppingOversizedLine) {
          if (ch === "\n") {
            droppingOversizedLine = false;
            start = i + 1;
          } else if (ch === "\r") {
            if (i === chunk.length - 1) {
              pendingTrailingCr = true;
              start = chunk.length;
              break;
            }
            droppingOversizedLine = false;
            if (chunk[i + 1] === "\n") {
              i += 1;
            }
            start = i + 1;
          }
          continue;
        }

        if (ch === "\n") {
          const seg = chunk.slice(start, i);
          if (buffer.length + seg.length > MAX_SSE_BUFFER_CHARS) {
            buffer = "";
            droppingOversizedFrame = true;
          } else {
            const line = buffer ? buffer + seg : seg;
            buffer = "";
            processLine(line);
          }
          start = i + 1;
        } else if (ch === "\r") {
          if (i === chunk.length - 1) {
            const seg = chunk.slice(start, i);
            if (buffer.length + seg.length > MAX_SSE_BUFFER_CHARS) {
              buffer = "";
              droppingOversizedFrame = true;
              droppingOversizedLine = true;
            } else {
              buffer = buffer ? buffer + seg : seg;
            }
            pendingTrailingCr = true;
            start = chunk.length;
            break;
          }
          const seg = chunk.slice(start, i);
          if (buffer.length + seg.length > MAX_SSE_BUFFER_CHARS) {
            buffer = "";
            droppingOversizedFrame = true;
          } else {
            const line = buffer ? buffer + seg : seg;
            buffer = "";
            processLine(line);
          }
          if (chunk[i + 1] === "\n") {
            i += 1;
          }
          start = i + 1;
        }
      }

      const remainder = chunk.slice(start);
      if (!droppingOversizedLine && remainder.length > 0) {
        if (buffer.length + remainder.length > MAX_SSE_BUFFER_CHARS) {
          buffer = "";
          droppingOversizedFrame = true;
          droppingOversizedLine = true;
        } else {
          buffer += remainder;
        }
      }
    },
    /**
     * Finalizes EOF cleanly per WHATWG SSE semantics: if a trailing `\r` completed a
     * blank-line delimiter, process it; discard any unterminated partial frame.
     */
    flush() {
      if (pendingTrailingCr && !droppingOversizedLine && buffer === "") {
        processLine("");
      }
      buffer = "";
      pendingTrailingCr = false;
      droppingOversizedLine = false;
      resetFrame();
    },
  };
}

export interface ChatSessionListParams {
  org_id?: string;
  agent_id?: string;
  scope_kind?: components["schemas"]["ChatScopeKind"];
  product_id?: string;
  project_id?: string;
  ticket_id?: string;
  include_archived?: boolean;
}

function isErrorResponse(value: unknown): value is ErrorResponse {
  return (
    typeof value === "object" &&
    value !== null &&
    !Array.isArray(value) &&
    typeof (value as Record<string, unknown>).error === "string" &&
    typeof (value as Record<string, unknown>).message === "string"
  );
}

export const CREDENTIAL_ID_PATTERN = /^[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+)*$/;
export const SAVED_VIEW_ID_PATTERN = /^[A-Za-z0-9_-]{1,128}$/;
/**
 * Printable visible ASCII (0x21..=0x7E) without whitespace or control characters.
 * Enforced before `Headers.set` so malformed tokens never trigger Fetch `TypeError`
 * exceptions that could echo raw secret values into error messages.
 */
export const HEADER_TOKEN_PATTERN = /^[\x21-\x7E]+$/;
const MAX_ENTITY_ID_LEN = 128;

function assertValidDomainId(value: string, fieldName: string): void {
  if (
    value.length === 0 ||
    value.length > MAX_ENTITY_ID_LEN ||
    !CREDENTIAL_ID_PATTERN.test(value)
  ) {
    throw new TypeError(
      `${fieldName} must be a valid identifier (1..=128 ASCII alphanumeric, '.', '_', or '-' characters; no leading/trailing '.' or '..').`,
    );
  }
}

function assertValidSavedViewId(viewId: string): void {
  if (!SAVED_VIEW_ID_PATTERN.test(viewId)) {
    throw new TypeError(
      "viewId must be a valid saved view identifier (1..=128 ASCII alphanumeric, '_', or '-' characters).",
    );
  }
}

function assertValidRoutineId(routineId: string): void {
  if (!SAVED_VIEW_ID_PATTERN.test(routineId)) {
    throw new TypeError(
      "routineId must be a valid routine identifier (1..=128 ASCII alphanumeric, '_', or '-' characters).",
    );
  }
}

const VALID_RUNTIME_KINDS = new Set<string>([
  "codex",
  "antigravity",
  "cursor_cloud",
]);

function assertValidRuntimeKind(runtimeKind: string): void {
  if (!VALID_RUNTIME_KINDS.has(runtimeKind)) {
    throw new TypeError(
      "runtimeKind must be one of 'codex', 'antigravity', or 'cursor_cloud'.",
    );
  }
}

function assertValidHeaderToken(
  token: string,
  kind: "bearer" | "csrf",
): string {
  if (!HEADER_TOKEN_PATTERN.test(token)) {
    throw new TypeError(
      kind === "bearer"
        ? "Bearer token contains invalid HTTP header characters."
        : "CSRF token contains invalid HTTP header characters.",
    );
  }
  return token;
}

function isAbortError(error: unknown, signal?: AbortSignal): boolean {
  return (
    Boolean(signal?.aborted) ||
    (error instanceof DOMException && error.name === "AbortError") ||
    (error instanceof Error && error.name === "AbortError")
  );
}

function normalizeBaseUrl(baseUrl?: string): string {
  return (baseUrl ?? "").trim().replace(/\/+$/, "");
}

function buildQueryString(
  entries: Record<string, string | number | boolean | undefined>,
): string {
  const params = new URLSearchParams();
  for (const [key, value] of Object.entries(entries)) {
    if (value === undefined || value === "") {
      continue;
    }
    params.set(key, String(value));
  }
  const encoded = params.toString();
  return encoded ? `?${encoded}` : "";
}

export interface GetChatSessionOptions {
  orgId?: string;
  limit?: number;
  beforeSeq?: number;
  signal?: AbortSignal;
}

export interface ListChatTurnsOptions {
  orgId?: string;
  limit?: number;
  beforeTurnSeq?: number;
  signal?: AbortSignal;
}

export interface ListChatEventsParams {
  orgId?: string;
  sinceSeq?: number;
  excludeDeltas?: boolean;
}

export interface DispatchApiClient {
  getHealth(signal?: AbortSignal): Promise<JsonResponse<"/healthz", "get">>;
  getMeta(signal?: AbortSignal): Promise<JsonResponse<"/api/v1/meta", "get">>;
  getAuthMe(
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/auth/me", "get">>;
  getCsrfToken(
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/auth/csrf", "get">>;
  logout(
    options?: MutationRequestOptions,
  ): Promise<JsonResponse<"/api/v1/auth/logout", "post">>;
  startDesktopLogin(
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/auth/desktop/start", "post">>;
  exchangeDesktopCode(
    body: JsonRequestBody<"/api/v1/auth/desktop/exchange", "post">,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/auth/desktop/exchange", "post">>;
  issueWorkerToken(
    body: JsonRequestBody<"/api/v1/auth/worker-tokens", "post">,
    options?: MutationRequestOptions,
  ): Promise<JsonResponse<"/api/v1/auth/worker-tokens", "post", 201>>;
  revokeWorkerToken(
    tokenId: components["schemas"]["CredentialId"],
    options?: MutationRequestOptions,
  ): Promise<
    JsonResponse<"/api/v1/auth/worker-tokens/{token_id}/revoke", "post">
  >;
  getWorkerMe(
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/worker/me", "get">>;

  // Owner workspace API
  getDashboard(
    orgId?: string,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/dashboard", "get">>;
  listTickets(
    params?: TicketListParams,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/tickets", "get">>;
  createTicket(
    body: JsonRequestBody<"/api/v1/tickets", "post">,
    options?: MutationRequestOptions,
  ): Promise<JsonResponse<"/api/v1/tickets", "post", 201>>;
  getTicketDetail(
    ticketId: components["schemas"]["TicketId"],
    orgId?: string,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/tickets/{ticket_id}", "get">>;
  updateTicket(
    ticketId: components["schemas"]["TicketId"],
    body: JsonRequestBody<"/api/v1/tickets/{ticket_id}", "patch">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/tickets/{ticket_id}", "patch">>;
  transitionTicketStage(
    ticketId: components["schemas"]["TicketId"],
    body: JsonRequestBody<"/api/v1/tickets/{ticket_id}/stage", "post">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/tickets/{ticket_id}/stage", "post">>;
  stopTicket(
    ticketId: components["schemas"]["TicketId"],
    body?: JsonRequestBody<"/api/v1/tickets/{ticket_id}/stop", "post">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/tickets/{ticket_id}/stop", "post">>;
  resumeTicket(
    ticketId: components["schemas"]["TicketId"],
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/tickets/{ticket_id}/stop", "delete">>;
  searchWorkspace(
    params: WorkspaceSearchParams,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/search", "get">>;
  listSavedViews(
    orgId?: string,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/saved-views", "get">>;
  createSavedView(
    body: JsonRequestBody<"/api/v1/saved-views", "post">,
    options?: MutationRequestOptions,
  ): Promise<JsonResponse<"/api/v1/saved-views", "post", 201>>;
  deleteSavedView(
    viewId: string,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/saved-views/{view_id}", "delete">>;

  // Decision Inbox
  listInbox(
    params?: InboxListParams,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/inbox", "get">>;
  resolveInboxCard(
    cardId: components["schemas"]["DecisionCardId"],
    body: JsonRequestBody<"/api/v1/inbox/{card_id}/resolve", "post">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/inbox/{card_id}/resolve", "post">>;

  // Agents & Teams
  listAgentsAndTeams(
    orgId?: string,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/agents", "get">>;
  createAgent(
    body: JsonRequestBody<"/api/v1/agents", "post">,
    options?: MutationRequestOptions,
  ): Promise<JsonResponse<"/api/v1/agents", "post", 201>>;
  updateAgentConfig(
    agentId: components["schemas"]["AgentId"],
    body: JsonRequestBody<"/api/v1/agents/{agent_id}", "patch">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/agents/{agent_id}", "patch">>;
  updateTeam(
    teamId: components["schemas"]["TeamId"],
    body: JsonRequestBody<"/api/v1/teams/{team_id}", "patch">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/teams/{team_id}", "patch">>;
  rotateAgentToken(
    agentId: components["schemas"]["AgentId"],
    body?: JsonRequestBody<"/api/v1/agents/{agent_id}/tokens/rotate", "post">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/agents/{agent_id}/tokens/rotate", "post">>;
  createRosterRequest(
    body: JsonRequestBody<"/api/v1/agents/roster-requests", "post">,
    options?: MutationRequestOptions,
  ): Promise<JsonResponse<"/api/v1/agents/roster-requests", "post", 201>>;

  // Projects & Routines
  listProjects(
    params?: ProjectListParams,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/projects", "get">>;
  createProject(
    body: JsonRequestBody<"/api/v1/projects", "post">,
    options?: MutationRequestOptions,
  ): Promise<JsonResponse<"/api/v1/projects", "post", 201>>;
  stopProject(
    projectId: components["schemas"]["ProjectId"],
    body?: JsonRequestBody<"/api/v1/projects/{project_id}/stop", "post">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/projects/{project_id}/stop", "post">>;
  resumeProject(
    projectId: components["schemas"]["ProjectId"],
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/projects/{project_id}/stop", "delete">>;
  listRoutines(
    orgId?: string,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/routines", "get">>;
  createRoutine(
    body: JsonRequestBody<"/api/v1/routines", "post">,
    options?: MutationRequestOptions,
  ): Promise<JsonResponse<"/api/v1/routines", "post", 201>>;
  updateRoutine(
    routineId: string,
    body: JsonRequestBody<"/api/v1/routines/{routine_id}", "patch">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/routines/{routine_id}", "patch">>;

  // Products & Settings
  listProducts(
    orgId?: string,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/products", "get">>;
  createProduct(
    body: JsonRequestBody<"/api/v1/products", "post">,
    options?: MutationRequestOptions,
  ): Promise<JsonResponse<"/api/v1/products", "post", 201>>;
  updateProduct(
    productId: components["schemas"]["ProductId"],
    body: JsonRequestBody<"/api/v1/products/{product_id}", "patch">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/products/{product_id}", "patch">>;
  updateProductPolicy(
    productId: components["schemas"]["ProductId"],
    body: JsonRequestBody<"/api/v1/products/{product_id}/policy", "patch">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/products/{product_id}/policy", "patch">>;
  getSettings(
    orgId?: string,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/settings", "get">>;
  updateLinearMappings(
    teamId: components["schemas"]["TeamId"],
    body: JsonRequestBody<"/api/v1/settings/linear-mappings/{team_id}", "patch">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<
    JsonResponse<"/api/v1/settings/linear-mappings/{team_id}", "patch">
  >;

  // Runtime Provider Setup & Official Browser OAuth
  listProviders(
    orgId?: string,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/providers", "get">>;
  updateProvider(
    runtimeKind: components["schemas"]["RuntimeKind"],
    body: JsonRequestBody<"/api/v1/providers/{runtime_kind}", "put">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/providers/{runtime_kind}", "put">>;
  startProviderAuth(
    runtimeKind: components["schemas"]["RuntimeKind"],
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<
    JsonResponse<"/api/v1/providers/{runtime_kind}/auth/start", "post">
  >;
  getProviderAuthStatus(
    runtimeKind: components["schemas"]["RuntimeKind"],
    orgId?: string,
    signal?: AbortSignal,
  ): Promise<
    JsonResponse<"/api/v1/providers/{runtime_kind}/auth/status", "get">
  >;
  submitProviderAuthCode(
    runtimeKind: components["schemas"]["RuntimeKind"],
    body: JsonRequestBody<
      "/api/v1/providers/{runtime_kind}/auth/submit-code",
      "post"
    >,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<
    JsonResponse<"/api/v1/providers/{runtime_kind}/auth/submit-code", "post">
  >;
  cancelProviderAuth(
    runtimeKind: components["schemas"]["RuntimeKind"],
    options?: MutationRequestOptions & { orgId?: string; sessionId?: string },
  ): Promise<
    JsonResponse<"/api/v1/providers/{runtime_kind}/auth/cancel", "post">
  >;
  testProvider(
    runtimeKind: components["schemas"]["RuntimeKind"],
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/providers/{runtime_kind}/test", "post">>;
  deleteProviderCredentials(
    runtimeKind: components["schemas"]["RuntimeKind"],
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<
    JsonResponse<"/api/v1/providers/{runtime_kind}/credentials", "delete">
  >;

  // Linked Remote Hosts & Per-Agent Single-Harness Auth
  listHosts(
    orgId?: string,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/hosts", "get">>;
  createHostPairingToken(
    body: JsonRequestBody<"/api/v1/hosts/pairing-tokens", "post">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/hosts/pairing-tokens", "post", 201>>;
  updateHost(
    hostId: components["schemas"]["HostId"],
    body: JsonRequestBody<"/api/v1/hosts/{host_id}", "patch">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/hosts/{host_id}", "patch">>;
  renameHost(
    hostId: components["schemas"]["HostId"],
    body: JsonRequestBody<"/api/v1/hosts/{host_id}", "patch">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/hosts/{host_id}", "patch">>;
  unlinkHost(
    hostId: components["schemas"]["HostId"],
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/hosts/{host_id}", "delete">>;
  getAgentAuth(
    agentId: components["schemas"]["AgentId"],
    orgId?: string,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/agents/{agent_id}/auth", "get">>;
  updateAgentAuth(
    agentId: components["schemas"]["AgentId"],
    body: JsonRequestBody<"/api/v1/agents/{agent_id}/auth", "put">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/agents/{agent_id}/auth", "put">>;
  startAgentAuth(
    agentId: components["schemas"]["AgentId"],
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/agents/{agent_id}/auth/start", "post">>;
  getAgentAuthStatus(
    agentId: components["schemas"]["AgentId"],
    orgId?: string,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/agents/{agent_id}/auth/status", "get">>;
  submitAgentAuthCode(
    agentId: components["schemas"]["AgentId"],
    body: JsonRequestBody<"/api/v1/agents/{agent_id}/auth/submit-code", "post">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<
    JsonResponse<"/api/v1/agents/{agent_id}/auth/submit-code", "post">
  >;
  cancelAgentAuth(
    agentId: components["schemas"]["AgentId"],
    options?: MutationRequestOptions & { orgId?: string; sessionId?: string },
  ): Promise<JsonResponse<"/api/v1/agents/{agent_id}/auth/cancel", "post">>;
  testAgentAuth(
    agentId: components["schemas"]["AgentId"],
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/agents/{agent_id}/auth/test", "post">>;
  signOutAgentAuth(
    agentId: components["schemas"]["AgentId"],
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/agents/{agent_id}/auth", "delete">>;
  listAgentModels(
    agentId: components["schemas"]["AgentId"],
    orgId?: string,
    signal?: AbortSignal,
    options?: { includeDisallowed?: boolean },
  ): Promise<JsonResponse<"/api/v1/agents/{agent_id}/models", "get">>;
  getModelPolicy(
    orgId?: string,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/settings/model-policy", "get">>;
  updateModelPolicy(
    body: JsonRequestBody<"/api/v1/settings/model-policy", "put">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/settings/model-policy", "put">>;

  // Workspace AI Assistant
  sendAiChat(
    body: JsonRequestBody<"/api/v1/ai/chat", "post">,
    options?: MutationRequestOptions,
  ): Promise<JsonResponse<"/api/v1/ai/chat", "post">>;

  // Interactive Agent Chat Sessions
  listChatSessions(
    params?: ChatSessionListParams,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/chat/sessions", "get">>;
  createChatSession(
    body: JsonRequestBody<"/api/v1/chat/sessions", "post">,
    options?: MutationRequestOptions,
  ): Promise<JsonResponse<"/api/v1/chat/sessions", "post", 201>>;
  getChatSession(
    sessionId: components["schemas"]["ChatSessionId"],
    orgIdOrOptions?: string | GetChatSessionOptions,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/chat/sessions/{session_id}", "get">>;
  updateChatSession(
    sessionId: components["schemas"]["ChatSessionId"],
    body: JsonRequestBody<"/api/v1/chat/sessions/{session_id}", "patch">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/chat/sessions/{session_id}", "patch">>;
  postChatMessage(
    sessionId: components["schemas"]["ChatSessionId"],
    body: JsonRequestBody<"/api/v1/chat/sessions/{session_id}/messages", "post">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<
    JsonResponse<"/api/v1/chat/sessions/{session_id}/messages", "post">
  >;
  listChatProviders(
    orgId?: string,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/chat/providers", "get">>;
  listChatSkills(
    optionsOrSignal?:
      | AbortSignal
      | { orgId?: string; sessionId?: string; signal?: AbortSignal },
  ): Promise<JsonResponse<"/api/v1/chat/skills", "get">>;
  compactChatSession(
    sessionId: components["schemas"]["ChatSessionId"],
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<
    JsonResponse<"/api/v1/chat/sessions/{session_id}/compact", "post">
  >;
  createChatTurn(
    sessionId: components["schemas"]["ChatSessionId"],
    body: JsonRequestBody<"/api/v1/chat/sessions/{session_id}/turns", "post">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<
    JsonResponse<"/api/v1/chat/sessions/{session_id}/turns", "post", 202>
  >;
  listChatTurns(
    sessionId: components["schemas"]["ChatSessionId"],
    orgIdOrOptions?: string | ListChatTurnsOptions,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/chat/sessions/{session_id}/turns", "get">>;
  interruptChatTurn(
    sessionId: components["schemas"]["ChatSessionId"],
    turnId: components["schemas"]["ChatTurnId"],
    body?: components["schemas"]["InterruptChatTurnRequest"],
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<
    JsonResponse<
      "/api/v1/chat/sessions/{session_id}/turns/{turn_id}/interrupt",
      "post"
    >
  >;
  steerChatTurn(
    sessionId: components["schemas"]["ChatSessionId"],
    turnId: components["schemas"]["ChatTurnId"],
    body: JsonRequestBody<
      "/api/v1/chat/sessions/{session_id}/turns/{turn_id}/steer",
      "post"
    >,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<
    JsonResponse<
      "/api/v1/chat/sessions/{session_id}/turns/{turn_id}/steer",
      "post"
    >
  >;
  listChatEvents(
    sessionId: components["schemas"]["ChatSessionId"],
    params?: ListChatEventsParams,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/chat/sessions/{session_id}/events", "get">>;
  markChatSessionRead(
    sessionId: components["schemas"]["ChatSessionId"],
    body?: components["schemas"]["MarkChatSessionReadRequest"],
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/chat/sessions/{session_id}/read", "post">>;
  getChatTurnDiff(
    sessionId: components["schemas"]["ChatSessionId"],
    turnId: components["schemas"]["ChatTurnId"],
    orgId?: string,
    signal?: AbortSignal,
  ): Promise<
    JsonResponse<
      "/api/v1/chat/sessions/{session_id}/turns/{turn_id}/diff",
      "get"
    >
  >;
  rollbackChatCheckpoint(
    sessionId: components["schemas"]["ChatSessionId"],
    turnId: components["schemas"]["ChatTurnId"],
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<
    JsonResponse<
      "/api/v1/chat/sessions/{session_id}/checkpoints/{turn_id}/rollback",
      "post"
    >
  >;
  resolveChatApproval(
    sessionId: components["schemas"]["ChatSessionId"],
    decisionCardId: components["schemas"]["DecisionCardId"],
    body: JsonRequestBody<
      "/api/v1/chat/sessions/{session_id}/approvals/{decision_card_id}/resolve",
      "post"
    >,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<
    JsonResponse<
      "/api/v1/chat/sessions/{session_id}/approvals/{decision_card_id}/resolve",
      "post"
    >
  >;
  chatSessionStreamUrl(
    sessionId: components["schemas"]["ChatSessionId"],
    params?: { orgId?: string; sinceSeq?: number },
  ): string;
  chatSessionWsUrl(
    sessionId: components["schemas"]["ChatSessionId"],
    params?: { orgId?: string; sinceSeq?: number },
  ): string;
  orgChatStreamUrl(orgId?: string): string;
  openChatSessionStream(
    sessionId: components["schemas"]["ChatSessionId"],
    options: ChatSessionStreamOptions,
  ): ChatStreamSubscription;
  openGlobalChatStream(
    options: GlobalChatStreamOptions,
  ): ChatStreamSubscription;

  // Multi-Agent Comms Rooms
  listCommsRooms(
    orgIdOrParams?: string | CommsRoomListParams,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/comms/rooms", "get">>;
  createCommsRoom(
    body: JsonRequestBody<"/api/v1/comms/rooms", "post">,
    options?: MutationRequestOptions,
  ): Promise<JsonResponse<"/api/v1/comms/rooms", "post", 201>>;
  getCommsRoomDetail(
    roomId: components["schemas"]["RoomId"],
    orgId?: string,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/comms/rooms/{room_id}", "get">>;
  postCommsRoomMessage(
    roomId: components["schemas"]["RoomId"],
    body: JsonRequestBody<"/api/v1/comms/rooms/{room_id}/messages", "post">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<
    JsonResponse<"/api/v1/comms/rooms/{room_id}/messages", "post", 201>
  >;
  pauseCommsRoom(
    roomId: components["schemas"]["RoomId"],
    orgIdOrOptions?:
      | string
      | (MutationRequestOptions & {
          orgId?: string;
          body?: components["schemas"]["PauseCommsRoomRequest"];
        }),
  ): Promise<JsonResponse<"/api/v1/comms/rooms/{room_id}/pause", "post">>;
  continueCommsRoom(
    roomId: components["schemas"]["RoomId"],
    orgIdOrOptions?: string | (MutationRequestOptions & { orgId?: string }),
  ): Promise<JsonResponse<"/api/v1/comms/rooms/{room_id}/continue", "post">>;
  closeCommsRoom(
    roomId: components["schemas"]["RoomId"],
    orgIdOrOptions?: string | (MutationRequestOptions & { orgId?: string }),
  ): Promise<JsonResponse<"/api/v1/comms/rooms/{room_id}/close", "post">>;
  resolveCommsRoomApproval(
    roomId: components["schemas"]["RoomId"],
    cardId: components["schemas"]["DecisionCardId"],
    body: JsonRequestBody<
      "/api/v1/comms/rooms/{room_id}/approvals/{card_id}/resolve",
      "post"
    >,
    orgIdOrOptions?: string | (MutationRequestOptions & { orgId?: string }),
  ): Promise<
    JsonResponse<
      "/api/v1/comms/rooms/{room_id}/approvals/{card_id}/resolve",
      "post"
    >
  >;
  answerQuestion(
    questionId: string,
    body: JsonRequestBody<"/api/v1/questions/{question_id}/answer", "post">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/questions/{question_id}/answer", "post">>;
  dismissQuestion(
    questionId: string,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/questions/{question_id}/dismiss", "post">>;
  inviteCommsRoomParticipant(
    roomId: components["schemas"]["RoomId"],
    body: JsonRequestBody<
      "/api/v1/comms/rooms/{room_id}/participants",
      "post"
    >,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<
    JsonResponse<"/api/v1/comms/rooms/{room_id}/participants", "post", 201>
  >;
  commsEventsStreamUrl(orgId?: string): string;
  openCommsEventsStream(
    options: CommsEventsStreamOptions,
  ): ChatStreamSubscription;
}

export function createApiClient(
  options: ApiClientOptions = {},
): DispatchApiClient {
  const baseUrl = normalizeBaseUrl(options.baseUrl);
  const fetchFn = options.fetchImpl ?? globalThis.fetch.bind(globalThis);

  async function resolveOptionalToken(
    provider?: TokenProvider,
  ): Promise<string | undefined> {
    if (!provider) {
      return undefined;
    }
    const raw = await provider();
    const trimmed = raw?.trim();
    return trimmed ? trimmed : undefined;
  }

  async function requestJson<T>(
    path: string,
    init: {
      method: "GET" | "POST" | "PUT" | "PATCH" | "DELETE";
      auth: "none" | "owner" | "owner-cookie" | "worker";
      body?: unknown;
      csrfToken?: string;
      signal?: AbortSignal;
    },
  ): Promise<T> {
    const headers = new Headers({ Accept: "application/json" });
    if (init.body !== undefined) {
      headers.set("Content-Type", "application/json");
    }

    const bearer =
      init.auth === "owner" || init.auth === "worker"
        ? await resolveOptionalToken(options.getBearerToken)
        : undefined;

    if (bearer !== undefined) {
      headers.set("Authorization", `Bearer ${assertValidHeaderToken(bearer, "bearer")}`);
    }

    const isCookieAuth =
      init.auth === "owner-cookie" ||
      (init.auth === "owner" && bearer === undefined);

    if (init.method !== "GET" && isCookieAuth) {
      let csrf =
        init.csrfToken?.trim() ||
        (await resolveOptionalToken(options.getCsrfToken));
      if (!csrf) {
        const fetched = await requestJson<
          JsonResponse<"/api/v1/auth/csrf", "get">
        >("/api/v1/auth/csrf", {
          method: "GET",
          auth: "owner-cookie",
          signal: init.signal,
        });
        if (typeof fetched?.csrf_token !== "string") {
          throw new ApiError(
            500,
            "invalid_csrf_response",
            "CSRF endpoint returned an invalid token payload.",
          );
        }
        csrf = fetched.csrf_token.trim() || undefined;
      }
      if (csrf !== undefined) {
        headers.set(CSRF_HEADER_NAME, assertValidHeaderToken(csrf, "csrf"));
      }
    }

    // Scope `options.credentials` exclusively to cookie-authenticated requests;
    // public (`none`), `worker`, and bearer-authenticated requests always omit cookies.
    const credentials: RequestCredentials = isCookieAuth
      ? (options.credentials ?? "include")
      : "omit";

    const response = await fetchFn(`${baseUrl}${path}`, {
      method: init.method,
      headers,
      credentials,
      body: init.body !== undefined ? JSON.stringify(init.body) : undefined,
      signal: init.signal,
    });

    if (!response.ok) {
      let parsedError: unknown = null;
      try {
        parsedError = await response.json();
      } catch (err) {
        if (isAbortError(err, init.signal)) {
          throw err;
        }
      }
      if (isErrorResponse(parsedError)) {
        throw new ApiError(
          response.status,
          parsedError.error,
          parsedError.message,
        );
      }
      throw new ApiError(
        response.status,
        "http_error",
        `Request to ${path} failed with HTTP ${response.status}.`,
      );
    }

    let parsed: unknown;
    try {
      parsed = await response.json();
    } catch (err) {
      if (isAbortError(err, init.signal) || !(err instanceof SyntaxError)) {
        throw err;
      }
      throw new ApiError(
        response.status,
        "invalid_json",
        `Response from ${path} did not contain valid JSON.`,
      );
    }

    if (parsed === null) {
      throw new ApiError(
        response.status,
        "invalid_json",
        `Response from ${path} returned an unexpected null JSON payload.`,
      );
    }

    return parsed as T;
  }

  /**
   * Keeps one SSE connection alive until it is closed. Lost connections are retried with
   * capped backoff, without limit by default. A connection that goes silent is replaced, and
   * the browser coming back online or the tab becoming visible skips the rest of any wait.
   *
   * Every callback may close the stream, or set off a new connection, before it returns. So
   * whatever runs after one first checks that it has not been replaced.
   */
  function openSseStream<T>(config: {
    buildUrl: () => string;
    signal?: AbortSignal;
    initialRetryMs?: number;
    maxRetryMs?: number;
    maxRetries?: number;
    keepaliveTimeoutMs?: number;
    onFrame: (payload: T, frame: ParsedSseFrame) => void;
    onOpen?: () => void;
    onError?: (error: unknown) => void;
    onStateChange?: (state: ChatStreamState) => void;
  }): ChatStreamSubscription {
    let closed = false;
    let activeController: AbortController | null = null;
    let activeReader: ReadableStreamDefaultReader<Uint8Array> | null = null;
    let retryTimer: ReturnType<typeof setTimeout> | null = null;
    let stableOpenTimer: ReturnType<typeof setTimeout> | null = null;
    let keepaliveTimer: ReturnType<typeof setTimeout> | null = null;
    /** Counts the connections begun and dropped, so that each can tell it has been replaced. */
    let generation = 0;
    let lastActivityAt = 0;
    /**
     * When the current connection was begun, or opened. Zero if it was begun without a network,
     * or the network went away since.
     */
    let freshSince = 0;
    let retryCount = 0;
    let isFirstAttempt = true;

    const initialRetryMs = Math.max(50, config.initialRetryMs ?? 1_000);
    const maxRetryMs = Math.max(
      initialRetryMs,
      config.maxRetryMs ?? SSE_MAX_RETRY_MS,
    );
    const maxRetries = config.maxRetries ?? Number.POSITIVE_INFINITY;
    const keepaliveTimeoutMs =
      config.keepaliveTimeoutMs ?? SSE_KEEPALIVE_TIMEOUT_MS;

    const clearConnectionTimers = () => {
      if (stableOpenTimer !== null) {
        clearTimeout(stableOpenTimer);
        stableOpenTimer = null;
      }
      if (keepaliveTimer !== null) {
        clearTimeout(keepaliveTimer);
        keepaliveTimer = null;
      }
    };

    const setState = (state: ChatStreamState) => {
      if (!closed || state === "closed") {
        config.onStateChange?.(state);
      }
    };

    /** Ends the current attempt or wait. The `connect` call behind it returns quietly. */
    const dropConnection = () => {
      generation += 1;
      clearConnectionTimers();
      if (retryTimer !== null) {
        clearTimeout(retryTimer);
        retryTimer = null;
      }
      const readerToCancel = activeReader;
      activeReader = null;
      if (readerToCancel) {
        void readerToCancel.cancel().catch(() => {});
      }
      activeController?.abort();
      activeController = null;
    };

    const reconnectNow = () => {
      dropConnection();
      retryCount = 0;
      void connect();
    };

    const onOnline = () => {
      if (
        activeController !== null &&
        Date.now() - freshSince < SSE_WAKE_COALESCE_MS
      ) {
        // Should it fail after all, the next attempt must not wait for long.
        retryCount = 0;
        return;
      }
      reconnectNow();
    };

    const onOffline = () => {
      freshSince = 0;
    };

    const onVisibilityChange = () => {
      if (document.visibilityState !== "visible") return;
      // Timers stand still while a device sleeps, so the clock tells more than the watchdog.
      const isSilent = Date.now() - lastActivityAt > keepaliveTimeoutMs / 2;
      if (activeController === null || isSilent) {
        reconnectNow();
      }
    };

    const close = () => {
      if (closed) return;
      closed = true;
      dropConnection();
      if (typeof window !== "undefined") {
        window.removeEventListener("online", onOnline);
        window.removeEventListener("offline", onOffline);
        document.removeEventListener("visibilitychange", onVisibilityChange);
      }
      config.signal?.removeEventListener("abort", close);
      setState("closed");
    };

    if (config.signal?.aborted) {
      close();
      return { close };
    }
    config.signal?.addEventListener("abort", close, { once: true });
    if (typeof window !== "undefined") {
      window.addEventListener("online", onOnline);
      window.addEventListener("offline", onOffline);
      document.addEventListener("visibilitychange", onVisibilityChange);
    }

    const scheduleReconnect = (err: unknown) => {
      clearConnectionTimers();
      if (closed) return;
      const attempt = generation;
      const isReplaced = () => closed || generation !== attempt;
      config.onError?.(err);
      if (isReplaced()) return;
      if (retryCount >= maxRetries) {
        setState("error");
        return;
      }
      const baseDelay = Math.min(
        maxRetryMs,
        initialRetryMs * Math.pow(2, retryCount),
      );
      const jitteredDelay = Math.min(
        maxRetryMs,
        Math.max(50, Math.round(baseDelay * (0.75 + Math.random() * 0.5))),
      );
      retryCount += 1;
      setState("reconnecting");
      if (isReplaced()) return;
      retryTimer = setTimeout(() => {
        retryTimer = null;
        if (!closed) {
          void connect();
        }
      }, jitteredDelay);
    };

    /** Restarts the watchdog, which replaces a connection that is open but dead. */
    const noteActivity = () => {
      lastActivityAt = Date.now();
      if (keepaliveTimer !== null) {
        clearTimeout(keepaliveTimer);
      }
      keepaliveTimer = setTimeout(() => {
        keepaliveTimer = null;
        dropConnection();
        scheduleReconnect(
          new Error(`SSE stream was silent for ${keepaliveTimeoutMs}ms.`),
        );
      }, keepaliveTimeoutMs);
    };

    const connect = async () => {
      if (closed) return;
      generation += 1;
      const attempt = generation;
      const isStale = () => closed || generation !== attempt;
      const controller = new AbortController();
      activeController = controller;
      freshSince = globalThis.navigator?.onLine === false ? 0 : Date.now();
      noteActivity();
      const state = isFirstAttempt ? "connecting" : "reconnecting";
      isFirstAttempt = false;
      setState(state);

      try {
        if (isStale()) {
          return;
        }
        // Keep headers strictly within the backend CORS allowlist (Accept + optional Authorization).
        const headers = new Headers({
          Accept: "text/event-stream",
        });
        const bearer = await resolveOptionalToken(options.getBearerToken);
        if (isStale()) {
          return;
        }
        if (bearer !== undefined) {
          headers.set(
            "Authorization",
            `Bearer ${assertValidHeaderToken(bearer, "bearer")}`,
          );
        }
        const isCookieAuth = bearer === undefined;
        const credentials: RequestCredentials = isCookieAuth
          ? (options.credentials ?? "include")
          : "omit";

        const url = config.buildUrl();
        const response = await fetchFn(url, {
          method: "GET",
          headers,
          cache: "no-store",
          credentials,
          signal: controller.signal,
        });

        if (isStale()) {
          return;
        }

        if (!response.ok) {
          // The status alone decides what happens next. Its body only explains it, so neither
          // the watchdog nor a body that never ends may turn a final answer into a retry.
          const isFinal = !isTransientStatus(response.status);
          clearConnectionTimers();
          const parsedError = await readErrorBody(
            response,
            SSE_ERROR_BODY_TIMEOUT_MS,
            controller.signal,
          );
          if (isStale()) {
            return;
          }
          const apiErr = isErrorResponse(parsedError)
            ? new ApiError(
                response.status,
                parsedError.error,
                parsedError.message,
              )
            : new ApiError(
                response.status,
                "http_error",
                `Stream request to ${url} failed with HTTP ${response.status}.`,
              );
          if (!isFinal) {
            scheduleReconnect(apiErr);
            return;
          }
          config.onError?.(apiErr);
          if (!isStale()) {
            setState("error");
          }
          return;
        }

        const contentType = response.headers.get("content-type") ?? "";
        if (!contentType.toLowerCase().includes("text/event-stream")) {
          scheduleReconnect(
            new ApiError(
              response.status,
              "invalid_content_type",
              `Expected text/event-stream from ${url} but received "${contentType || "unknown"}".`,
            ),
          );
          return;
        }

        // Only reset retry backoff after a valid event frame arrives or the stream stays open >= 5s.
        freshSince = Date.now();
        noteActivity();
        stableOpenTimer = setTimeout(() => {
          stableOpenTimer = null;
          retryCount = 0;
        }, SSE_STABLE_OPEN_RESET_MS);

        setState("open");
        if (isStale()) {
          return;
        }
        config.onOpen?.();
        if (isStale()) {
          return;
        }

        const parser = createSseParser((frame) => {
          if (isStale() || !frame.data) return;
          let payload: unknown;
          try {
            payload = JSON.parse(frame.data);
          } catch {
            // Ignore malformed SSE JSON frames rather than tearing down the stream.
            return;
          }
          if (!isPlainJsonObject(payload)) {
            return;
          }
          retryCount = 0;
          try {
            config.onFrame(payload as T, frame);
          } catch (err) {
            // A bug in the handler says nothing about the stream: report it and read on.
            console.error("Stream event handler failed.", err);
            config.onError?.(err);
          }
        });

        if (!response.body) {
          const text = await response.text();
          if (!isStale()) {
            parser.push(text);
            parser.flush();
          }
        } else {
          const reader = response.body.getReader();
          activeReader = reader;
          const decoder = new TextDecoder();
          try {
            while (!isStale()) {
              const { done, value } = await reader.read();
              if (done || isStale()) break;
              noteActivity();
              parser.push(decoder.decode(value, { stream: true }));
            }
            if (!isStale()) {
              parser.push(decoder.decode());
              parser.flush();
            }
          } finally {
            if (activeReader === reader) {
              activeReader = null;
            }
            try {
              reader.releaseLock();
            } catch {
              // ignore lock release errors after cancellation
            }
          }
        }

        if (!isStale()) {
          scheduleReconnect(new Error("SSE stream closed by server."));
        }
      } catch (err) {
        if (isStale()) {
          return;
        }
        scheduleReconnect(err);
      } finally {
        // Releases a response that was never read to its end.
        controller.abort();
        // A replaced connection must leave its successor's timers alone.
        if (activeController === controller) {
          activeController = null;
          clearConnectionTimers();
        }
      }
    };

    void connect();
    return { close };
  }

  return {
    getHealth(signal) {
      return requestJson("/healthz", { method: "GET", auth: "none", signal });
    },
    getMeta(signal) {
      return requestJson("/api/v1/meta", {
        method: "GET",
        auth: "none",
        signal,
      });
    },
    getAuthMe(signal) {
      return requestJson("/api/v1/auth/me", {
        method: "GET",
        auth: "owner",
        signal,
      });
    },
    getCsrfToken(signal) {
      return requestJson("/api/v1/auth/csrf", {
        method: "GET",
        auth: "owner-cookie",
        signal,
      });
    },
    logout(opts) {
      return requestJson("/api/v1/auth/logout", {
        method: "POST",
        auth: "owner",
        csrfToken: opts?.csrfToken,
        signal: opts?.signal,
      });
    },
    startDesktopLogin(signal) {
      return requestJson("/api/v1/auth/desktop/start", {
        method: "POST",
        auth: "none",
        signal,
      });
    },
    exchangeDesktopCode(body, signal) {
      return requestJson("/api/v1/auth/desktop/exchange", {
        method: "POST",
        auth: "none",
        body,
        signal,
      });
    },
    issueWorkerToken(body, opts) {
      return requestJson("/api/v1/auth/worker-tokens", {
        method: "POST",
        auth: "owner",
        body,
        csrfToken: opts?.csrfToken,
        signal: opts?.signal,
      });
    },
    async revokeWorkerToken(tokenId, opts) {
      assertValidDomainId(tokenId, "tokenId");
      return requestJson(
        `/api/v1/auth/worker-tokens/${encodeURIComponent(tokenId)}/revoke`,
        {
          method: "POST",
          auth: "owner",
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    getWorkerMe(signal) {
      return requestJson("/api/v1/worker/me", {
        method: "GET",
        auth: "worker",
        signal,
      });
    },

    getDashboard(orgId, signal) {
      const qs = buildQueryString({ org_id: orgId });
      return requestJson(`/api/v1/dashboard${qs}`, {
        method: "GET",
        auth: "owner",
        signal,
      });
    },
    listTickets(params, signal) {
      const qs = buildQueryString({
        org_id: params?.org_id,
        product_id: params?.product_id,
        project_id: params?.project_id,
        stage: params?.stage,
        agent_id: params?.agent_id,
        kind: params?.kind,
        blocked_only: params?.blocked_only ? true : undefined,
        include_completed: params?.include_completed ? true : undefined,
        q: params?.q,
      });
      return requestJson(`/api/v1/tickets${qs}`, {
        method: "GET",
        auth: "owner",
        signal,
      });
    },
    createTicket(body, opts) {
      return requestJson("/api/v1/tickets", {
        method: "POST",
        auth: "owner",
        body,
        csrfToken: opts?.csrfToken,
        signal: opts?.signal,
      });
    },
    async getTicketDetail(ticketId, orgId, signal) {
      assertValidDomainId(ticketId, "ticketId");
      const qs = buildQueryString({ org_id: orgId });
      return requestJson(
        `/api/v1/tickets/${encodeURIComponent(ticketId)}${qs}`,
        {
          method: "GET",
          auth: "owner",
          signal,
        },
      );
    },
    async updateTicket(ticketId, body, opts) {
      assertValidDomainId(ticketId, "ticketId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/tickets/${encodeURIComponent(ticketId)}${qs}`,
        {
          method: "PATCH",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    async transitionTicketStage(ticketId, body, opts) {
      assertValidDomainId(ticketId, "ticketId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/tickets/${encodeURIComponent(ticketId)}/stage${qs}`,
        {
          method: "POST",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    async stopTicket(ticketId, body = {}, opts) {
      assertValidDomainId(ticketId, "ticketId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/tickets/${encodeURIComponent(ticketId)}/stop${qs}`,
        {
          method: "POST",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    async resumeTicket(ticketId, opts) {
      assertValidDomainId(ticketId, "ticketId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/tickets/${encodeURIComponent(ticketId)}/stop${qs}`,
        {
          method: "DELETE",
          auth: "owner",
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    searchWorkspace(params, signal) {
      const qs = buildQueryString({
        org_id: params.org_id,
        q: params.q,
        limit: params.limit,
      });
      return requestJson(`/api/v1/search${qs}`, {
        method: "GET",
        auth: "owner",
        signal,
      });
    },
    listSavedViews(orgId, signal) {
      const qs = buildQueryString({ org_id: orgId });
      return requestJson(`/api/v1/saved-views${qs}`, {
        method: "GET",
        auth: "owner",
        signal,
      });
    },
    createSavedView(body, opts) {
      return requestJson("/api/v1/saved-views", {
        method: "POST",
        auth: "owner",
        body,
        csrfToken: opts?.csrfToken,
        signal: opts?.signal,
      });
    },
    async deleteSavedView(viewId, opts) {
      assertValidSavedViewId(viewId);
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/saved-views/${encodeURIComponent(viewId)}${qs}`,
        {
          method: "DELETE",
          auth: "owner",
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },

    listInbox(params, signal) {
      const qs = buildQueryString({
        org_id: params?.org_id,
        status: params?.status,
        kind: params?.kind,
        product_id: params?.product_id,
        project_id: params?.project_id,
      });
      return requestJson(`/api/v1/inbox${qs}`, {
        method: "GET",
        auth: "owner",
        signal,
      });
    },
    async resolveInboxCard(cardId, body, opts) {
      assertValidDomainId(cardId, "cardId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/inbox/${encodeURIComponent(cardId)}/resolve${qs}`,
        {
          method: "POST",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },

    listAgentsAndTeams(orgId, signal) {
      const qs = buildQueryString({ org_id: orgId });
      return requestJson(`/api/v1/agents${qs}`, {
        method: "GET",
        auth: "owner",
        signal,
      });
    },
    createAgent(body, opts) {
      return requestJson("/api/v1/agents", {
        method: "POST",
        auth: "owner",
        body,
        csrfToken: opts?.csrfToken,
        signal: opts?.signal,
      });
    },
    async updateAgentConfig(agentId, body, opts) {
      assertValidDomainId(agentId, "agentId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/agents/${encodeURIComponent(agentId)}${qs}`,
        {
          method: "PATCH",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    async rotateAgentToken(agentId, body = {}, opts) {
      assertValidDomainId(agentId, "agentId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/agents/${encodeURIComponent(agentId)}/tokens/rotate${qs}`,
        {
          method: "POST",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    createRosterRequest(body, opts) {
      return requestJson("/api/v1/agents/roster-requests", {
        method: "POST",
        auth: "owner",
        body,
        csrfToken: opts?.csrfToken,
        signal: opts?.signal,
      });
    },

    listProjects(params, signal) {
      const qs = buildQueryString({
        org_id: params?.org_id,
        product_id: params?.product_id,
        status: params?.status,
      });
      return requestJson(`/api/v1/projects${qs}`, {
        method: "GET",
        auth: "owner",
        signal,
      });
    },
    createProject(body, opts) {
      return requestJson("/api/v1/projects", {
        method: "POST",
        auth: "owner",
        body,
        csrfToken: opts?.csrfToken,
        signal: opts?.signal,
      });
    },
    async stopProject(projectId, body = {}, opts) {
      assertValidDomainId(projectId, "projectId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/projects/${encodeURIComponent(projectId)}/stop${qs}`,
        {
          method: "POST",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    async resumeProject(projectId, opts) {
      assertValidDomainId(projectId, "projectId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/projects/${encodeURIComponent(projectId)}/stop${qs}`,
        {
          method: "DELETE",
          auth: "owner",
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    listRoutines(orgId, signal) {
      const qs = buildQueryString({ org_id: orgId });
      return requestJson(`/api/v1/routines${qs}`, {
        method: "GET",
        auth: "owner",
        signal,
      });
    },
    createRoutine(body, opts) {
      return requestJson("/api/v1/routines", {
        method: "POST",
        auth: "owner",
        body,
        csrfToken: opts?.csrfToken,
        signal: opts?.signal,
      });
    },
    async updateRoutine(routineId, body, opts) {
      assertValidRoutineId(routineId);
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/routines/${encodeURIComponent(routineId)}${qs}`,
        {
          method: "PATCH",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },

    listProducts(orgId, signal) {
      const qs = buildQueryString({ org_id: orgId });
      return requestJson(`/api/v1/products${qs}`, {
        method: "GET",
        auth: "owner",
        signal,
      });
    },
    createProduct(body, opts) {
      return requestJson("/api/v1/products", {
        method: "POST",
        auth: "owner",
        body,
        csrfToken: opts?.csrfToken,
        signal: opts?.signal,
      });
    },
    async updateProduct(productId, body, opts) {
      assertValidDomainId(productId, "productId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/products/${encodeURIComponent(productId)}${qs}`,
        {
          method: "PATCH",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    async updateProductPolicy(productId, body, opts) {
      assertValidDomainId(productId, "productId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/products/${encodeURIComponent(productId)}/policy${qs}`,
        {
          method: "PATCH",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    getSettings(orgId, signal) {
      const qs = buildQueryString({ org_id: orgId });
      return requestJson(`/api/v1/settings${qs}`, {
        method: "GET",
        auth: "owner",
        signal,
      });
    },
    async updateLinearMappings(teamId, body, opts) {
      assertValidDomainId(teamId, "teamId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/settings/linear-mappings/${encodeURIComponent(teamId)}${qs}`,
        {
          method: "PATCH",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },

    listProviders(orgId, signal) {
      const qs = buildQueryString({ org_id: orgId });
      return requestJson(`/api/v1/providers${qs}`, {
        method: "GET",
        auth: "owner",
        signal,
      });
    },
    async updateProvider(runtimeKind, body, opts) {
      assertValidRuntimeKind(runtimeKind);
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/providers/${encodeURIComponent(runtimeKind)}${qs}`,
        {
          method: "PUT",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    async startProviderAuth(runtimeKind, opts) {
      assertValidRuntimeKind(runtimeKind);
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/providers/${encodeURIComponent(runtimeKind)}/auth/start${qs}`,
        {
          method: "POST",
          auth: "owner",
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    async getProviderAuthStatus(runtimeKind, orgId, signal) {
      assertValidRuntimeKind(runtimeKind);
      const qs = buildQueryString({ org_id: orgId });
      return requestJson(
        `/api/v1/providers/${encodeURIComponent(runtimeKind)}/auth/status${qs}`,
        {
          method: "GET",
          auth: "owner",
          signal,
        },
      );
    },
    async submitProviderAuthCode(runtimeKind, body, opts) {
      assertValidRuntimeKind(runtimeKind);
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/providers/${encodeURIComponent(runtimeKind)}/auth/submit-code${qs}`,
        {
          method: "POST",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    async cancelProviderAuth(runtimeKind, opts) {
      assertValidRuntimeKind(runtimeKind);
      const qs = buildQueryString({
        org_id: opts?.orgId,
        session_id: opts?.sessionId,
      });
      return requestJson(
        `/api/v1/providers/${encodeURIComponent(runtimeKind)}/auth/cancel${qs}`,
        {
          method: "POST",
          auth: "owner",
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    async testProvider(runtimeKind, opts) {
      assertValidRuntimeKind(runtimeKind);
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/providers/${encodeURIComponent(runtimeKind)}/test${qs}`,
        {
          method: "POST",
          auth: "owner",
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    async deleteProviderCredentials(runtimeKind, opts) {
      assertValidRuntimeKind(runtimeKind);
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/providers/${encodeURIComponent(runtimeKind)}/credentials${qs}`,
        {
          method: "DELETE",
          auth: "owner",
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },

    listHosts(orgId, signal) {
      const qs = buildQueryString({ org_id: orgId });
      return requestJson(`/api/v1/hosts${qs}`, {
        method: "GET",
        auth: "owner",
        signal,
      });
    },
    createHostPairingToken(body, opts) {
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(`/api/v1/hosts/pairing-tokens${qs}`, {
        method: "POST",
        auth: "owner",
        body,
        csrfToken: opts?.csrfToken,
        signal: opts?.signal,
      });
    },
    async updateHost(hostId, body, opts) {
      assertValidDomainId(hostId, "hostId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(`/api/v1/hosts/${encodeURIComponent(hostId)}${qs}`, {
        method: "PATCH",
        auth: "owner",
        body,
        csrfToken: opts?.csrfToken,
        signal: opts?.signal,
      });
    },
    async renameHost(hostId, body, opts) {
      assertValidDomainId(hostId, "hostId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(`/api/v1/hosts/${encodeURIComponent(hostId)}${qs}`, {
        method: "PATCH",
        auth: "owner",
        body,
        csrfToken: opts?.csrfToken,
        signal: opts?.signal,
      });
    },
    async unlinkHost(hostId, opts) {
      assertValidDomainId(hostId, "hostId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(`/api/v1/hosts/${encodeURIComponent(hostId)}${qs}`, {
        method: "DELETE",
        auth: "owner",
        csrfToken: opts?.csrfToken,
        signal: opts?.signal,
      });
    },
    async getAgentAuth(agentId, orgId, signal) {
      assertValidDomainId(agentId, "agentId");
      const qs = buildQueryString({ org_id: orgId });
      return requestJson(
        `/api/v1/agents/${encodeURIComponent(agentId)}/auth${qs}`,
        {
          method: "GET",
          auth: "owner",
          signal,
        },
      );
    },
    async updateAgentAuth(agentId, body, opts) {
      assertValidDomainId(agentId, "agentId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/agents/${encodeURIComponent(agentId)}/auth${qs}`,
        {
          method: "PUT",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    async startAgentAuth(agentId, opts) {
      assertValidDomainId(agentId, "agentId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/agents/${encodeURIComponent(agentId)}/auth/start${qs}`,
        {
          method: "POST",
          auth: "owner",
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    async getAgentAuthStatus(agentId, orgId, signal) {
      assertValidDomainId(agentId, "agentId");
      const qs = buildQueryString({ org_id: orgId });
      return requestJson(
        `/api/v1/agents/${encodeURIComponent(agentId)}/auth/status${qs}`,
        {
          method: "GET",
          auth: "owner",
          signal,
        },
      );
    },
    async submitAgentAuthCode(agentId, body, opts) {
      assertValidDomainId(agentId, "agentId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/agents/${encodeURIComponent(agentId)}/auth/submit-code${qs}`,
        {
          method: "POST",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    async cancelAgentAuth(agentId, opts) {
      assertValidDomainId(agentId, "agentId");
      const qs = buildQueryString({
        org_id: opts?.orgId,
        session_id: opts?.sessionId,
      });
      return requestJson(
        `/api/v1/agents/${encodeURIComponent(agentId)}/auth/cancel${qs}`,
        {
          method: "POST",
          auth: "owner",
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    async testAgentAuth(agentId, opts) {
      assertValidDomainId(agentId, "agentId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/agents/${encodeURIComponent(agentId)}/auth/test${qs}`,
        {
          method: "POST",
          auth: "owner",
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    async signOutAgentAuth(agentId, opts) {
      assertValidDomainId(agentId, "agentId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/agents/${encodeURIComponent(agentId)}/auth${qs}`,
        {
          method: "DELETE",
          auth: "owner",
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    async listAgentModels(agentId, orgId, signal, options) {
      assertValidDomainId(agentId, "agentId");
      const qs = buildQueryString({
        org_id: orgId,
        include_disallowed: options?.includeDisallowed ? true : undefined,
      });
      return requestJson(
        `/api/v1/agents/${encodeURIComponent(agentId)}/models${qs}`,
        {
          method: "GET",
          auth: "owner",
          signal,
        },
      );
    },
    getModelPolicy(orgId, signal) {
      const qs = buildQueryString({ org_id: orgId });
      return requestJson(`/api/v1/settings/model-policy${qs}`, {
        method: "GET",
        auth: "owner",
        signal,
      });
    },
    updateModelPolicy(body, opts) {
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(`/api/v1/settings/model-policy${qs}`, {
        method: "PUT",
        auth: "owner",
        body,
        csrfToken: opts?.csrfToken,
        signal: opts?.signal,
      });
    },

    sendAiChat(body, opts) {
      return requestJson("/api/v1/ai/chat", {
        method: "POST",
        auth: "owner",
        body,
        csrfToken: opts?.csrfToken,
        signal: opts?.signal,
      });
    },

    listChatSessions(params, signal) {
      const qs = buildQueryString({
        org_id: params?.org_id,
        agent_id: params?.agent_id,
        scope_kind: params?.scope_kind,
        product_id: params?.product_id,
        project_id: params?.project_id,
        ticket_id: params?.ticket_id,
        include_archived: params?.include_archived ? true : undefined,
      });
      return requestJson(`/api/v1/chat/sessions${qs}`, {
        method: "GET",
        auth: "owner",
        signal,
      });
    },
    createChatSession(body, opts) {
      return requestJson("/api/v1/chat/sessions", {
        method: "POST",
        auth: "owner",
        body,
        csrfToken: opts?.csrfToken,
        signal: opts?.signal,
      });
    },
    async getChatSession(sessionId, orgIdOrOptions, signal) {
      assertValidDomainId(sessionId, "sessionId");
      const opts: GetChatSessionOptions =
        typeof orgIdOrOptions === "object" && orgIdOrOptions !== null
          ? orgIdOrOptions
          : { orgId: orgIdOrOptions, signal };
      const qs = buildQueryString({
        org_id: opts.orgId,
        limit:
          typeof opts.limit === "number" && Number.isFinite(opts.limit)
            ? Math.floor(opts.limit)
            : undefined,
        before_seq:
          typeof opts.beforeSeq === "number" && Number.isFinite(opts.beforeSeq)
            ? Math.floor(opts.beforeSeq)
            : undefined,
      });
      return requestJson(
        `/api/v1/chat/sessions/${encodeURIComponent(sessionId)}${qs}`,
        {
          method: "GET",
          auth: "owner",
          signal: opts.signal ?? signal,
        },
      );
    },
    async updateChatSession(sessionId, body, opts) {
      assertValidDomainId(sessionId, "sessionId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/chat/sessions/${encodeURIComponent(sessionId)}${qs}`,
        {
          method: "PATCH",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    async postChatMessage(sessionId, body, opts) {
      assertValidDomainId(sessionId, "sessionId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/chat/sessions/${encodeURIComponent(sessionId)}/messages${qs}`,
        {
          method: "POST",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    listChatProviders(orgId, signal) {
      const qs = buildQueryString({ org_id: orgId });
      return requestJson(`/api/v1/chat/providers${qs}`, {
        method: "GET",
        auth: "owner",
        signal,
      });
    },
    listChatSkills(optionsOrSignal) {
      const opts =
        optionsOrSignal && "aborted" in optionsOrSignal
          ? { signal: optionsOrSignal }
          : (optionsOrSignal ?? {});
      if (opts.sessionId !== undefined) {
        assertValidDomainId(opts.sessionId, "sessionId");
      }
      const qs = buildQueryString({
        org_id: opts.orgId,
        session_id: opts.sessionId,
      });
      return requestJson(`/api/v1/chat/skills${qs}`, {
        method: "GET",
        auth: "owner",
        signal: opts.signal,
      });
    },
    async compactChatSession(sessionId, opts) {
      assertValidDomainId(sessionId, "sessionId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/chat/sessions/${encodeURIComponent(sessionId)}/compact${qs}`,
        {
          method: "POST",
          auth: "owner",
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    async createChatTurn(sessionId, body, opts) {
      assertValidDomainId(sessionId, "sessionId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/chat/sessions/${encodeURIComponent(sessionId)}/turns${qs}`,
        {
          method: "POST",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    async listChatTurns(sessionId, orgIdOrOptions, signal) {
      assertValidDomainId(sessionId, "sessionId");
      const opts: ListChatTurnsOptions =
        typeof orgIdOrOptions === "object" && orgIdOrOptions !== null
          ? orgIdOrOptions
          : { orgId: orgIdOrOptions, signal };
      const qs = buildQueryString({
        org_id: opts.orgId,
        limit:
          typeof opts.limit === "number" && Number.isFinite(opts.limit)
            ? Math.floor(opts.limit)
            : undefined,
        before_turn_seq:
          typeof opts.beforeTurnSeq === "number" &&
          Number.isFinite(opts.beforeTurnSeq)
            ? Math.floor(opts.beforeTurnSeq)
            : undefined,
      });
      return requestJson(
        `/api/v1/chat/sessions/${encodeURIComponent(sessionId)}/turns${qs}`,
        {
          method: "GET",
          auth: "owner",
          signal: opts.signal ?? signal,
        },
      );
    },
    async interruptChatTurn(sessionId, turnId, body = {}, opts) {
      assertValidDomainId(sessionId, "sessionId");
      assertValidDomainId(turnId, "turnId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/chat/sessions/${encodeURIComponent(sessionId)}/turns/${encodeURIComponent(turnId)}/interrupt${qs}`,
        {
          method: "POST",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    async steerChatTurn(sessionId, turnId, body, opts) {
      assertValidDomainId(sessionId, "sessionId");
      assertValidDomainId(turnId, "turnId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/chat/sessions/${encodeURIComponent(sessionId)}/turns/${encodeURIComponent(turnId)}/steer${qs}`,
        {
          method: "POST",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    async listChatEvents(sessionId, params, signal) {
      assertValidDomainId(sessionId, "sessionId");
      const qs = buildQueryString({
        org_id: params?.orgId,
        since_seq: params?.sinceSeq,
        exclude_deltas: params?.excludeDeltas ? true : undefined,
      });
      return requestJson(
        `/api/v1/chat/sessions/${encodeURIComponent(sessionId)}/events${qs}`,
        {
          method: "GET",
          auth: "owner",
          signal,
        },
      );
    },
    async markChatSessionRead(sessionId, body = {}, opts) {
      assertValidDomainId(sessionId, "sessionId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/chat/sessions/${encodeURIComponent(sessionId)}/read${qs}`,
        {
          method: "POST",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    async getChatTurnDiff(sessionId, turnId, orgId, signal) {
      assertValidDomainId(sessionId, "sessionId");
      assertValidDomainId(turnId, "turnId");
      const qs = buildQueryString({ org_id: orgId });
      return requestJson(
        `/api/v1/chat/sessions/${encodeURIComponent(sessionId)}/turns/${encodeURIComponent(turnId)}/diff${qs}`,
        {
          method: "GET",
          auth: "owner",
          signal,
        },
      );
    },
    async rollbackChatCheckpoint(sessionId, turnId, opts) {
      assertValidDomainId(sessionId, "sessionId");
      assertValidDomainId(turnId, "turnId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/chat/sessions/${encodeURIComponent(sessionId)}/checkpoints/${encodeURIComponent(turnId)}/rollback${qs}`,
        {
          method: "POST",
          auth: "owner",
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    async resolveChatApproval(sessionId, decisionCardId, body, opts) {
      assertValidDomainId(sessionId, "sessionId");
      assertValidDomainId(decisionCardId, "decisionCardId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/chat/sessions/${encodeURIComponent(sessionId)}/approvals/${encodeURIComponent(decisionCardId)}/resolve${qs}`,
        {
          method: "POST",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    chatSessionStreamUrl(sessionId, params) {
      assertValidDomainId(sessionId, "sessionId");
      const qs = buildQueryString({
        org_id: params?.orgId,
        since_seq: params?.sinceSeq,
      });
      return `${baseUrl}/api/v1/chat/sessions/${encodeURIComponent(sessionId)}/stream${qs}`;
    },
    chatSessionWsUrl(sessionId, params) {
      assertValidDomainId(sessionId, "sessionId");
      const qs = buildQueryString({
        org_id: params?.orgId,
        since_seq: params?.sinceSeq,
      });
      let wsBase: string;
      if (/^https:\/\//i.test(baseUrl)) {
        wsBase = `wss://${baseUrl.slice("https://".length)}`;
      } else if (/^http:\/\//i.test(baseUrl)) {
        wsBase = `ws://${baseUrl.slice("http://".length)}`;
      } else if (baseUrl.startsWith("//")) {
        const wsProto =
          typeof globalThis.location !== "undefined" &&
          globalThis.location?.protocol === "https:"
            ? "wss:"
            : "ws:";
        wsBase = `${wsProto}${baseUrl}`;
      } else if (
        (baseUrl === "" || (baseUrl.startsWith("/") && !baseUrl.startsWith("//"))) &&
        typeof globalThis.location !== "undefined" &&
        globalThis.location?.host
      ) {
        const wsProto = globalThis.location.protocol === "https:" ? "wss:" : "ws:";
        wsBase = `${wsProto}//${globalThis.location.host}${baseUrl}`;
      } else {
        wsBase = baseUrl;
      }
      return `${wsBase}/api/v1/chat/sessions/${encodeURIComponent(sessionId)}/ws${qs}`;
    },
    orgChatStreamUrl(orgId) {
      const qs = buildQueryString({ org_id: orgId });
      return `${baseUrl}/api/v1/chat/stream${qs}`;
    },
    openChatSessionStream(sessionId, streamOpts) {
      assertValidDomainId(sessionId, "sessionId");
      const rawSince = streamOpts.sinceSeq ?? 0;
      let lastSeenSeq =
        Number.isFinite(rawSince) && rawSince > 0 ? Math.floor(rawSince) : 0;
      return openSseStream<components["schemas"]["AgentChatEventItem"]>({
        buildUrl: () => {
          const qs = buildQueryString({
            org_id: streamOpts.orgId,
            since_seq: lastSeenSeq > 0 ? lastSeenSeq : undefined,
          });
          return `${baseUrl}/api/v1/chat/sessions/${encodeURIComponent(sessionId)}/stream${qs}`;
        },
        signal: streamOpts.signal,
        initialRetryMs: streamOpts.initialRetryMs,
        maxRetryMs: streamOpts.maxRetryMs,
        maxRetries: streamOpts.maxRetries,
        keepaliveTimeoutMs: streamOpts.keepaliveTimeoutMs,
        onOpen: streamOpts.onOpen,
        onError: streamOpts.onError,
        onStateChange: streamOpts.onStateChange,
        onFrame: (payload, frame) => {
          const parsedId = frame.id ? Number(frame.id) : Number.NaN;
          const eventSeq =
            typeof payload?.seq === "number" && Number.isFinite(payload.seq)
              ? Math.floor(payload.seq)
              : Number.isFinite(parsedId)
                ? Math.floor(parsedId)
                : 0;
          if (eventSeq > 0 && eventSeq <= lastSeenSeq) {
            return;
          }
          if (eventSeq > lastSeenSeq) {
            lastSeenSeq = eventSeq;
          }
          streamOpts.onEvent(payload);
        },
      });
    },
    openGlobalChatStream(streamOpts) {
      return openSseStream<components["schemas"]["OrgChatStreamEvent"]>({
        buildUrl: () => {
          const qs = buildQueryString({ org_id: streamOpts.orgId });
          return `${baseUrl}/api/v1/chat/stream${qs}`;
        },
        signal: streamOpts.signal,
        initialRetryMs: streamOpts.initialRetryMs,
        maxRetryMs: streamOpts.maxRetryMs,
        maxRetries: streamOpts.maxRetries,
        keepaliveTimeoutMs: streamOpts.keepaliveTimeoutMs,
        onOpen: streamOpts.onOpen,
        onError: streamOpts.onError,
        onStateChange: streamOpts.onStateChange,
        onFrame: (payload) => {
          streamOpts.onEvent(payload);
        },
      });
    },
    async updateTeam(teamId, body, opts) {
      assertValidDomainId(teamId, "teamId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(`/api/v1/teams/${encodeURIComponent(teamId)}${qs}`, {
        method: "PATCH",
        auth: "owner",
        body,
        csrfToken: opts?.csrfToken,
        signal: opts?.signal,
      });
    },
    listCommsRooms(orgIdOrParams, signal) {
      const params: CommsRoomListParams =
        typeof orgIdOrParams === "object" && orgIdOrParams !== null
          ? orgIdOrParams
          : { org_id: orgIdOrParams };
      const qs = buildQueryString({
        org_id: params.org_id,
        status: params.status,
        limit:
          typeof params.limit === "number" && Number.isFinite(params.limit)
            ? Math.floor(params.limit)
            : undefined,
      });
      return requestJson(`/api/v1/comms/rooms${qs}`, {
        method: "GET",
        auth: "owner",
        signal,
      });
    },
    createCommsRoom(body, opts) {
      return requestJson("/api/v1/comms/rooms", {
        method: "POST",
        auth: "owner",
        body,
        csrfToken: opts?.csrfToken,
        signal: opts?.signal,
      });
    },
    async getCommsRoomDetail(roomId, orgId, signal) {
      assertValidDomainId(roomId, "roomId");
      const qs = buildQueryString({ org_id: orgId });
      return requestJson(
        `/api/v1/comms/rooms/${encodeURIComponent(roomId)}${qs}`,
        {
          method: "GET",
          auth: "owner",
          signal,
        },
      );
    },
    async postCommsRoomMessage(roomId, body, opts) {
      assertValidDomainId(roomId, "roomId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/comms/rooms/${encodeURIComponent(roomId)}/messages${qs}`,
        {
          method: "POST",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    async pauseCommsRoom(roomId, orgIdOrOptions) {
      assertValidDomainId(roomId, "roomId");
      const opts =
        typeof orgIdOrOptions === "object" && orgIdOrOptions !== null
          ? orgIdOrOptions
          : { orgId: orgIdOrOptions };
      const qs = buildQueryString({ org_id: opts.orgId });
      return requestJson(
        `/api/v1/comms/rooms/${encodeURIComponent(roomId)}/pause${qs}`,
        {
          method: "POST",
          auth: "owner",
          body: opts.body ?? {},
          csrfToken: opts.csrfToken,
          signal: opts.signal,
        },
      );
    },
    async continueCommsRoom(roomId, orgIdOrOptions) {
      assertValidDomainId(roomId, "roomId");
      const opts =
        typeof orgIdOrOptions === "object" && orgIdOrOptions !== null
          ? orgIdOrOptions
          : { orgId: orgIdOrOptions };
      const qs = buildQueryString({ org_id: opts.orgId });
      return requestJson(
        `/api/v1/comms/rooms/${encodeURIComponent(roomId)}/continue${qs}`,
        {
          method: "POST",
          auth: "owner",
          csrfToken: opts.csrfToken,
          signal: opts.signal,
        },
      );
    },
    async closeCommsRoom(roomId, orgIdOrOptions) {
      assertValidDomainId(roomId, "roomId");
      const opts =
        typeof orgIdOrOptions === "object" && orgIdOrOptions !== null
          ? orgIdOrOptions
          : { orgId: orgIdOrOptions };
      const qs = buildQueryString({ org_id: opts.orgId });
      return requestJson(
        `/api/v1/comms/rooms/${encodeURIComponent(roomId)}/close${qs}`,
        {
          method: "POST",
          auth: "owner",
          csrfToken: opts.csrfToken,
          signal: opts.signal,
        },
      );
    },
    async resolveCommsRoomApproval(roomId, cardId, body, orgIdOrOptions) {
      assertValidDomainId(roomId, "roomId");
      assertValidDomainId(cardId, "cardId");
      const opts =
        typeof orgIdOrOptions === "object" && orgIdOrOptions !== null
          ? orgIdOrOptions
          : { orgId: orgIdOrOptions };
      const qs = buildQueryString({ org_id: opts.orgId });
      return requestJson(
        `/api/v1/comms/rooms/${encodeURIComponent(roomId)}/approvals/${encodeURIComponent(cardId)}/resolve${qs}`,
        {
          method: "POST",
          auth: "owner",
          body,
          csrfToken: opts.csrfToken,
          signal: opts.signal,
        },
      );
    },
    async answerQuestion(questionId, body, opts) {
      assertValidDomainId(questionId, "questionId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/questions/${encodeURIComponent(questionId)}/answer${qs}`,
        {
          method: "POST",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    async dismissQuestion(questionId, opts) {
      assertValidDomainId(questionId, "questionId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/questions/${encodeURIComponent(questionId)}/dismiss${qs}`,
        {
          method: "POST",
          auth: "owner",
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    async inviteCommsRoomParticipant(roomId, body, opts) {
      assertValidDomainId(roomId, "roomId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/comms/rooms/${encodeURIComponent(roomId)}/participants${qs}`,
        {
          method: "POST",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    commsEventsStreamUrl(orgId) {
      const qs = buildQueryString({ org_id: orgId });
      return `${baseUrl}/api/v1/comms/events/stream${qs}`;
    },
    openCommsEventsStream(streamOpts) {
      return openSseStream<components["schemas"]["CommsStreamEvent"]>({
        buildUrl: () => {
          const qs = buildQueryString({ org_id: streamOpts.orgId });
          return `${baseUrl}/api/v1/comms/events/stream${qs}`;
        },
        signal: streamOpts.signal,
        initialRetryMs: streamOpts.initialRetryMs,
        maxRetryMs: streamOpts.maxRetryMs,
        maxRetries: streamOpts.maxRetries,
        keepaliveTimeoutMs: streamOpts.keepaliveTimeoutMs,
        onOpen: streamOpts.onOpen,
        onError: streamOpts.onError,
        onStateChange: streamOpts.onStateChange,
        onFrame: (payload) => {
          streamOpts.onEvent(payload);
        },
      });
    },
  };
}
