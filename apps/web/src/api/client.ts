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

export interface ApiClientOptions {
  baseUrl?: string;
  fetchImpl?: typeof fetch;
  getBearerToken?: () => string | null | undefined;
  getCsrfToken?: () => string | null | undefined;
  credentials?: RequestCredentials;
}

export interface MutationRequestOptions {
  csrfToken?: string;
  signal?: AbortSignal;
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
const MAX_CREDENTIAL_ID_LEN = 128;

function assertValidCredentialId(tokenId: string): void {
  if (
    tokenId.length === 0 ||
    tokenId.length > MAX_CREDENTIAL_ID_LEN ||
    !CREDENTIAL_ID_PATTERN.test(tokenId)
  ) {
    throw new TypeError(
      "tokenId must be a valid credential identifier (1..=128 ASCII alphanumeric, '.', '_', or '-' characters; no leading/trailing '.' or '..').",
    );
  }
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
}

export function createApiClient(
  options: ApiClientOptions = {},
): DispatchApiClient {
  const baseUrl = normalizeBaseUrl(options.baseUrl);
  const fetchFn = options.fetchImpl ?? globalThis.fetch.bind(globalThis);

  async function requestJson<T>(
    path: string,
    init: {
      method: "GET" | "POST";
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
        ? options.getBearerToken?.()?.trim() || undefined
        : undefined;

    if (bearer) {
      headers.set("Authorization", `Bearer ${bearer}`);
    }

    if (init.method !== "GET" && init.auth === "owner" && !bearer) {
      const csrf =
        init.csrfToken?.trim() || options.getCsrfToken?.()?.trim() || undefined;
      if (csrf) {
        headers.set(CSRF_HEADER_NAME, csrf);
      }
    }

    const credentials: RequestCredentials =
      options.credentials ??
      (init.auth === "none" || init.auth === "worker" || bearer
        ? "omit"
        : "include");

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
      assertValidCredentialId(tokenId);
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
  };
}
