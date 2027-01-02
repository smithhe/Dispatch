import type { paths } from "./generated/schema";
import { ApiError, isAbortError, isErrorResponse } from "./errors";

export const CSRF_HEADER_NAME = "x-dispatch-csrf";

export type JsonResponse<
  Path extends keyof paths,
  Method extends keyof paths[Path],
  Status extends number = 200,
> = paths[Path][Method] extends {
  responses: Record<Status, { content: { "application/json": infer Body } }>;
}
  ? Body
  : never;

export type JsonRequestBody<
  Path extends keyof paths,
  Method extends keyof paths[Path],
> = paths[Path][Method] extends {
  requestBody: { content: { "application/json": infer Body } };
}
  ? Body
  : never;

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

export interface RequestJsonInit {
  method: "GET" | "POST" | "PUT" | "PATCH" | "DELETE";
  auth: "none" | "owner" | "owner-cookie" | "worker";
  body?: unknown;
  csrfToken?: string;
  signal?: AbortSignal;
}

export interface HttpTransport {
  readonly baseUrl: string;
  readonly fetchFn: typeof fetch;
  readonly options: ApiClientOptions;
  requestJson<T>(path: string, init: RequestJsonInit): Promise<T>;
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

export function assertValidDomainId(value: string, fieldName: string): void {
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

export function assertValidSavedViewId(viewId: string): void {
  if (!SAVED_VIEW_ID_PATTERN.test(viewId)) {
    throw new TypeError(
      "viewId must be a valid saved view identifier (1..=128 ASCII alphanumeric, '_', or '-' characters).",
    );
  }
}

export function assertValidRoutineId(routineId: string): void {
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

export function assertValidRuntimeKind(runtimeKind: string): void {
  if (!VALID_RUNTIME_KINDS.has(runtimeKind)) {
    throw new TypeError(
      "runtimeKind must be one of 'codex', 'antigravity', or 'cursor_cloud'.",
    );
  }
}

export function assertValidHeaderToken(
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

export function normalizeBaseUrl(baseUrl?: string): string {
  return (baseUrl ?? "").trim().replace(/\/+$/, "");
}

export function buildQueryString(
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

export async function resolveOptionalToken(
  provider?: TokenProvider,
): Promise<string | undefined> {
  if (!provider) {
    return undefined;
  }
  const raw = await provider();
  const trimmed = raw?.trim();
  return trimmed ? trimmed : undefined;
}

export function createHttpTransport(
  options: ApiClientOptions = {},
): HttpTransport {
  const baseUrl = normalizeBaseUrl(options.baseUrl);
  const fetchFn = options.fetchImpl ?? globalThis.fetch.bind(globalThis);

  async function requestJson<T>(
    path: string,
    init: RequestJsonInit,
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
      headers.set(
        "Authorization",
        `Bearer ${assertValidHeaderToken(bearer, "bearer")}`,
      );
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
    baseUrl,
    fetchFn,
    options,
    requestJson,
  };
}
