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
  project_id?: string;
  goal_id?: string;
  stage?: components["schemas"]["TicketStage"];
  agent_id?: string;
  kind?: components["schemas"]["TicketKind"];
  blocked_only?: boolean;
  q?: string;
}

export interface WorkspaceSearchParams {
  org_id?: string;
  q: string;
  limit?: number;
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
      method: "GET" | "POST" | "PATCH" | "DELETE";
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
        project_id: params?.project_id,
        goal_id: params?.goal_id,
        stage: params?.stage,
        agent_id: params?.agent_id,
        kind: params?.kind,
        blocked_only: params?.blocked_only ? true : undefined,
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
  };
}
