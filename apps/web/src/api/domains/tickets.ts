import type { components } from "../generated/schema";
import {
  assertValidDomainId,
  assertValidSavedViewId,
  buildQueryString,
  type HttpTransport,
  type JsonRequestBody,
  type JsonResponse,
  type MutationRequestOptions,
} from "../http";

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

export interface TicketsDomainClient {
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
}

export function createTicketsDomain(http: HttpTransport): TicketsDomainClient {
  const { requestJson } = http;

  return {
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
  };
}
