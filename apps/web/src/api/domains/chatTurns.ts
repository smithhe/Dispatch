import type { components } from "../generated/schema";
import {
  assertValidDomainId,
  buildQueryString,
  type HttpTransport,
  type JsonRequestBody,
  type JsonResponse,
  type MutationRequestOptions,
} from "../http";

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

export interface ChatTurnsDomainClient {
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
}

export function createChatTurnsDomain(
  http: HttpTransport,
): ChatTurnsDomainClient {
  const { requestJson } = http;

  return {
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
  };
}
