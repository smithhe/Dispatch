import type { components } from "../generated/schema";
import {
  assertValidDomainId,
  buildQueryString,
  type HttpTransport,
  type JsonRequestBody,
  type JsonResponse,
  type MutationRequestOptions,
} from "../http";

export interface HostsDomainClient {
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
}

export function createHostsDomain(http: HttpTransport): HostsDomainClient {
  const { requestJson } = http;

  return {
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
  };
}
