import type { components } from "../generated/schema";
import {
  assertValidDomainId,
  type HttpTransport,
  type JsonRequestBody,
  type JsonResponse,
  type MutationRequestOptions,
} from "../http";

export interface AuthDomainClient {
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

export function createAuthDomain(http: HttpTransport): AuthDomainClient {
  const { requestJson } = http;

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
  };
}
