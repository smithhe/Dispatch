import type { components } from "../generated/schema";
import {
  assertValidRuntimeKind,
  buildQueryString,
  type HttpTransport,
  type JsonRequestBody,
  type JsonResponse,
  type MutationRequestOptions,
} from "../http";

export interface ProvidersDomainClient {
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
}

export function createProvidersDomain(
  http: HttpTransport,
): ProvidersDomainClient {
  const { requestJson } = http;

  return {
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
  };
}
