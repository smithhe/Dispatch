import type { components } from "../generated/schema";
import {
  assertValidDomainId,
  buildQueryString,
  type HttpTransport,
  type JsonRequestBody,
  type JsonResponse,
  type MutationRequestOptions,
} from "../http";

export interface AgentsDomainClient {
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
}

export function createAgentsDomain(http: HttpTransport): AgentsDomainClient {
  const { requestJson } = http;

  return {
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
  };
}
