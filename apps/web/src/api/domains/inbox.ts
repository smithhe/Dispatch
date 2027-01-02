import type { components } from "../generated/schema";
import {
  assertValidDomainId,
  buildQueryString,
  type HttpTransport,
  type JsonRequestBody,
  type JsonResponse,
  type MutationRequestOptions,
} from "../http";

export interface InboxListParams {
  org_id?: string;
  status?: components["schemas"]["InboxStatusFilter"];
  kind?: components["schemas"]["OwnerDecisionCardKind"];
  product_id?: string;
  project_id?: string;
}

export interface InboxDomainClient {
  listInbox(
    params?: InboxListParams,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/inbox", "get">>;
  resolveInboxCard(
    cardId: components["schemas"]["DecisionCardId"],
    body: JsonRequestBody<"/api/v1/inbox/{card_id}/resolve", "post">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/inbox/{card_id}/resolve", "post">>;
  answerQuestion(
    questionId: string,
    body: JsonRequestBody<"/api/v1/questions/{question_id}/answer", "post">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/questions/{question_id}/answer", "post">>;
  dismissQuestion(
    questionId: string,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/questions/{question_id}/dismiss", "post">>;
}

export function createInboxDomain(http: HttpTransport): InboxDomainClient {
  const { requestJson } = http;

  return {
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
  };
}
