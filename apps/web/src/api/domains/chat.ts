import type { components } from "../generated/schema";
import {
  assertValidDomainId,
  buildQueryString,
  type HttpTransport,
  type JsonRequestBody,
  type JsonResponse,
  type MutationRequestOptions,
} from "../http";
import type {
  ChatStreamState,
  ChatStreamSubscription,
  OpenSseStreamFn,
} from "../sse/stream";

export interface ChatSessionListParams {
  org_id?: string;
  agent_id?: string;
  scope_kind?: components["schemas"]["ChatScopeKind"];
  product_id?: string;
  project_id?: string;
  ticket_id?: string;
  include_archived?: boolean;
}

export interface GetChatSessionOptions {
  orgId?: string;
  limit?: number;
  beforeSeq?: number;
  signal?: AbortSignal;
}

export interface ChatSessionStreamOptions {
  orgId?: string;
  sinceSeq?: number;
  signal?: AbortSignal;
  initialRetryMs?: number;
  maxRetryMs?: number;
  maxRetries?: number;
  /** How long the connection may stay silent before it is replaced. */
  keepaliveTimeoutMs?: number;
  onEvent: (event: components["schemas"]["AgentChatEventItem"]) => void;
  onOpen?: () => void;
  onError?: (error: unknown) => void;
  onStateChange?: (state: ChatStreamState) => void;
}

export interface GlobalChatStreamOptions {
  orgId?: string;
  signal?: AbortSignal;
  initialRetryMs?: number;
  maxRetryMs?: number;
  maxRetries?: number;
  /** How long the connection may stay silent before it is replaced. */
  keepaliveTimeoutMs?: number;
  onEvent: (event: components["schemas"]["OrgChatStreamEvent"]) => void;
  onOpen?: () => void;
  onError?: (error: unknown) => void;
  onStateChange?: (state: ChatStreamState) => void;
}

export interface ChatDomainClient {
  sendAiChat(
    body: JsonRequestBody<"/api/v1/ai/chat", "post">,
    options?: MutationRequestOptions,
  ): Promise<JsonResponse<"/api/v1/ai/chat", "post">>;
  listChatSessions(
    params?: ChatSessionListParams,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/chat/sessions", "get">>;
  createChatSession(
    body: JsonRequestBody<"/api/v1/chat/sessions", "post">,
    options?: MutationRequestOptions,
  ): Promise<JsonResponse<"/api/v1/chat/sessions", "post", 201>>;
  getChatSession(
    sessionId: components["schemas"]["ChatSessionId"],
    orgIdOrOptions?: string | GetChatSessionOptions,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/chat/sessions/{session_id}", "get">>;
  updateChatSession(
    sessionId: components["schemas"]["ChatSessionId"],
    body: JsonRequestBody<"/api/v1/chat/sessions/{session_id}", "patch">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/chat/sessions/{session_id}", "patch">>;
  postChatMessage(
    sessionId: components["schemas"]["ChatSessionId"],
    body: JsonRequestBody<"/api/v1/chat/sessions/{session_id}/messages", "post">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<
    JsonResponse<"/api/v1/chat/sessions/{session_id}/messages", "post">
  >;
  listChatProviders(
    orgId?: string,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/chat/providers", "get">>;
  listChatSkills(
    optionsOrSignal?:
      | AbortSignal
      | { orgId?: string; sessionId?: string; signal?: AbortSignal },
  ): Promise<JsonResponse<"/api/v1/chat/skills", "get">>;
  compactChatSession(
    sessionId: components["schemas"]["ChatSessionId"],
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<
    JsonResponse<"/api/v1/chat/sessions/{session_id}/compact", "post">
  >;
  markChatSessionRead(
    sessionId: components["schemas"]["ChatSessionId"],
    body?: components["schemas"]["MarkChatSessionReadRequest"],
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<JsonResponse<"/api/v1/chat/sessions/{session_id}/read", "post">>;
  chatSessionStreamUrl(
    sessionId: components["schemas"]["ChatSessionId"],
    params?: { orgId?: string; sinceSeq?: number },
  ): string;
  chatSessionWsUrl(
    sessionId: components["schemas"]["ChatSessionId"],
    params?: { orgId?: string; sinceSeq?: number },
  ): string;
  orgChatStreamUrl(orgId?: string): string;
  openChatSessionStream(
    sessionId: components["schemas"]["ChatSessionId"],
    options: ChatSessionStreamOptions,
  ): ChatStreamSubscription;
  openGlobalChatStream(
    options: GlobalChatStreamOptions,
  ): ChatStreamSubscription;
}

export function createChatDomain(
  http: HttpTransport,
  openSseStream: OpenSseStreamFn,
): ChatDomainClient {
  const { baseUrl, requestJson } = http;

  return {
    sendAiChat(body, opts) {
      return requestJson("/api/v1/ai/chat", {
        method: "POST",
        auth: "owner",
        body,
        csrfToken: opts?.csrfToken,
        signal: opts?.signal,
      });
    },
    listChatSessions(params, signal) {
      const qs = buildQueryString({
        org_id: params?.org_id,
        agent_id: params?.agent_id,
        scope_kind: params?.scope_kind,
        product_id: params?.product_id,
        project_id: params?.project_id,
        ticket_id: params?.ticket_id,
        include_archived: params?.include_archived ? true : undefined,
      });
      return requestJson(`/api/v1/chat/sessions${qs}`, {
        method: "GET",
        auth: "owner",
        signal,
      });
    },
    createChatSession(body, opts) {
      return requestJson("/api/v1/chat/sessions", {
        method: "POST",
        auth: "owner",
        body,
        csrfToken: opts?.csrfToken,
        signal: opts?.signal,
      });
    },
    async getChatSession(sessionId, orgIdOrOptions, signal) {
      assertValidDomainId(sessionId, "sessionId");
      const opts: GetChatSessionOptions =
        typeof orgIdOrOptions === "object" && orgIdOrOptions !== null
          ? orgIdOrOptions
          : { orgId: orgIdOrOptions, signal };
      const qs = buildQueryString({
        org_id: opts.orgId,
        limit:
          typeof opts.limit === "number" && Number.isFinite(opts.limit)
            ? Math.floor(opts.limit)
            : undefined,
        before_seq:
          typeof opts.beforeSeq === "number" && Number.isFinite(opts.beforeSeq)
            ? Math.floor(opts.beforeSeq)
            : undefined,
      });
      return requestJson(
        `/api/v1/chat/sessions/${encodeURIComponent(sessionId)}${qs}`,
        {
          method: "GET",
          auth: "owner",
          signal: opts.signal ?? signal,
        },
      );
    },
    async updateChatSession(sessionId, body, opts) {
      assertValidDomainId(sessionId, "sessionId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/chat/sessions/${encodeURIComponent(sessionId)}${qs}`,
        {
          method: "PATCH",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    async postChatMessage(sessionId, body, opts) {
      assertValidDomainId(sessionId, "sessionId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/chat/sessions/${encodeURIComponent(sessionId)}/messages${qs}`,
        {
          method: "POST",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    listChatProviders(orgId, signal) {
      const qs = buildQueryString({ org_id: orgId });
      return requestJson(`/api/v1/chat/providers${qs}`, {
        method: "GET",
        auth: "owner",
        signal,
      });
    },
    listChatSkills(optionsOrSignal) {
      const opts =
        optionsOrSignal && "aborted" in optionsOrSignal
          ? { signal: optionsOrSignal }
          : (optionsOrSignal ?? {});
      if (opts.sessionId !== undefined) {
        assertValidDomainId(opts.sessionId, "sessionId");
      }
      const qs = buildQueryString({
        org_id: opts.orgId,
        session_id: opts.sessionId,
      });
      return requestJson(`/api/v1/chat/skills${qs}`, {
        method: "GET",
        auth: "owner",
        signal: opts.signal,
      });
    },
    async compactChatSession(sessionId, opts) {
      assertValidDomainId(sessionId, "sessionId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/chat/sessions/${encodeURIComponent(sessionId)}/compact${qs}`,
        {
          method: "POST",
          auth: "owner",
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    async markChatSessionRead(sessionId, body = {}, opts) {
      assertValidDomainId(sessionId, "sessionId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/chat/sessions/${encodeURIComponent(sessionId)}/read${qs}`,
        {
          method: "POST",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    chatSessionStreamUrl(sessionId, params) {
      assertValidDomainId(sessionId, "sessionId");
      const qs = buildQueryString({
        org_id: params?.orgId,
        since_seq: params?.sinceSeq,
      });
      return `${baseUrl}/api/v1/chat/sessions/${encodeURIComponent(sessionId)}/stream${qs}`;
    },
    chatSessionWsUrl(sessionId, params) {
      assertValidDomainId(sessionId, "sessionId");
      const qs = buildQueryString({
        org_id: params?.orgId,
        since_seq: params?.sinceSeq,
      });
      let wsBase: string;
      if (/^https:\/\//i.test(baseUrl)) {
        wsBase = `wss://${baseUrl.slice("https://".length)}`;
      } else if (/^http:\/\//i.test(baseUrl)) {
        wsBase = `ws://${baseUrl.slice("http://".length)}`;
      } else if (baseUrl.startsWith("//")) {
        const wsProto =
          typeof globalThis.location !== "undefined" &&
          globalThis.location?.protocol === "https:"
            ? "wss:"
            : "ws:";
        wsBase = `${wsProto}${baseUrl}`;
      } else if (
        (baseUrl === "" ||
          (baseUrl.startsWith("/") && !baseUrl.startsWith("//"))) &&
        typeof globalThis.location !== "undefined" &&
        globalThis.location?.host
      ) {
        const wsProto =
          globalThis.location.protocol === "https:" ? "wss:" : "ws:";
        wsBase = `${wsProto}//${globalThis.location.host}${baseUrl}`;
      } else {
        wsBase = baseUrl;
      }
      return `${wsBase}/api/v1/chat/sessions/${encodeURIComponent(sessionId)}/ws${qs}`;
    },
    orgChatStreamUrl(orgId) {
      const qs = buildQueryString({ org_id: orgId });
      return `${baseUrl}/api/v1/chat/stream${qs}`;
    },
    openChatSessionStream(sessionId, streamOpts) {
      assertValidDomainId(sessionId, "sessionId");
      const rawSince = streamOpts.sinceSeq ?? 0;
      let lastSeenSeq =
        Number.isFinite(rawSince) && rawSince > 0 ? Math.floor(rawSince) : 0;
      return openSseStream<components["schemas"]["AgentChatEventItem"]>({
        buildUrl: () => {
          const qs = buildQueryString({
            org_id: streamOpts.orgId,
            since_seq: lastSeenSeq > 0 ? lastSeenSeq : undefined,
          });
          return `${baseUrl}/api/v1/chat/sessions/${encodeURIComponent(sessionId)}/stream${qs}`;
        },
        signal: streamOpts.signal,
        initialRetryMs: streamOpts.initialRetryMs,
        maxRetryMs: streamOpts.maxRetryMs,
        maxRetries: streamOpts.maxRetries,
        keepaliveTimeoutMs: streamOpts.keepaliveTimeoutMs,
        onOpen: streamOpts.onOpen,
        onError: streamOpts.onError,
        onStateChange: streamOpts.onStateChange,
        onFrame: (payload, frame) => {
          const parsedId = frame.id ? Number(frame.id) : Number.NaN;
          const eventSeq =
            typeof payload?.seq === "number" && Number.isFinite(payload.seq)
              ? Math.floor(payload.seq)
              : Number.isFinite(parsedId)
                ? Math.floor(parsedId)
                : 0;
          if (eventSeq > 0 && eventSeq <= lastSeenSeq) {
            return;
          }
          if (eventSeq > lastSeenSeq) {
            lastSeenSeq = eventSeq;
          }
          streamOpts.onEvent(payload);
        },
      });
    },
    openGlobalChatStream(streamOpts) {
      return openSseStream<components["schemas"]["OrgChatStreamEvent"]>({
        buildUrl: () => {
          const qs = buildQueryString({ org_id: streamOpts.orgId });
          return `${baseUrl}/api/v1/chat/stream${qs}`;
        },
        signal: streamOpts.signal,
        initialRetryMs: streamOpts.initialRetryMs,
        maxRetryMs: streamOpts.maxRetryMs,
        maxRetries: streamOpts.maxRetries,
        keepaliveTimeoutMs: streamOpts.keepaliveTimeoutMs,
        onOpen: streamOpts.onOpen,
        onError: streamOpts.onError,
        onStateChange: streamOpts.onStateChange,
        onFrame: (payload) => {
          streamOpts.onEvent(payload);
        },
      });
    },
  };
}
