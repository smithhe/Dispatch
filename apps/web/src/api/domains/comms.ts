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

export interface CommsRoomListParams {
  org_id?: string;
  status?: components["schemas"]["CommsRoomStatus"];
  limit?: number;
}

export interface CommsEventsStreamOptions {
  orgId?: string;
  signal?: AbortSignal;
  initialRetryMs?: number;
  maxRetryMs?: number;
  maxRetries?: number;
  /** How long the connection may stay silent before it is replaced. */
  keepaliveTimeoutMs?: number;
  onEvent: (event: components["schemas"]["CommsStreamEvent"]) => void;
  onOpen?: () => void;
  onError?: (error: unknown) => void;
  onStateChange?: (state: ChatStreamState) => void;
}

export interface CommsDomainClient {
  listCommsRooms(
    orgIdOrParams?: string | CommsRoomListParams,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/comms/rooms", "get">>;
  createCommsRoom(
    body: JsonRequestBody<"/api/v1/comms/rooms", "post">,
    options?: MutationRequestOptions,
  ): Promise<JsonResponse<"/api/v1/comms/rooms", "post", 201>>;
  getCommsRoomDetail(
    roomId: components["schemas"]["RoomId"],
    orgId?: string,
    signal?: AbortSignal,
  ): Promise<JsonResponse<"/api/v1/comms/rooms/{room_id}", "get">>;
  postCommsRoomMessage(
    roomId: components["schemas"]["RoomId"],
    body: JsonRequestBody<"/api/v1/comms/rooms/{room_id}/messages", "post">,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<
    JsonResponse<"/api/v1/comms/rooms/{room_id}/messages", "post", 201>
  >;
  pauseCommsRoom(
    roomId: components["schemas"]["RoomId"],
    orgIdOrOptions?:
      | string
      | (MutationRequestOptions & {
          orgId?: string;
          body?: components["schemas"]["PauseCommsRoomRequest"];
        }),
  ): Promise<JsonResponse<"/api/v1/comms/rooms/{room_id}/pause", "post">>;
  continueCommsRoom(
    roomId: components["schemas"]["RoomId"],
    orgIdOrOptions?: string | (MutationRequestOptions & { orgId?: string }),
  ): Promise<JsonResponse<"/api/v1/comms/rooms/{room_id}/continue", "post">>;
  closeCommsRoom(
    roomId: components["schemas"]["RoomId"],
    orgIdOrOptions?: string | (MutationRequestOptions & { orgId?: string }),
  ): Promise<JsonResponse<"/api/v1/comms/rooms/{room_id}/close", "post">>;
  resolveCommsRoomApproval(
    roomId: components["schemas"]["RoomId"],
    cardId: components["schemas"]["DecisionCardId"],
    body: JsonRequestBody<
      "/api/v1/comms/rooms/{room_id}/approvals/{card_id}/resolve",
      "post"
    >,
    orgIdOrOptions?: string | (MutationRequestOptions & { orgId?: string }),
  ): Promise<
    JsonResponse<
      "/api/v1/comms/rooms/{room_id}/approvals/{card_id}/resolve",
      "post"
    >
  >;
  inviteCommsRoomParticipant(
    roomId: components["schemas"]["RoomId"],
    body: JsonRequestBody<
      "/api/v1/comms/rooms/{room_id}/participants",
      "post"
    >,
    options?: MutationRequestOptions & { orgId?: string },
  ): Promise<
    JsonResponse<"/api/v1/comms/rooms/{room_id}/participants", "post", 201>
  >;
  commsEventsStreamUrl(orgId?: string): string;
  openCommsEventsStream(
    options: CommsEventsStreamOptions,
  ): ChatStreamSubscription;
}

export function createCommsDomain(
  http: HttpTransport,
  openSseStream: OpenSseStreamFn,
): CommsDomainClient {
  const { baseUrl, requestJson } = http;

  return {
    listCommsRooms(orgIdOrParams, signal) {
      const params: CommsRoomListParams =
        typeof orgIdOrParams === "object" && orgIdOrParams !== null
          ? orgIdOrParams
          : { org_id: orgIdOrParams };
      const qs = buildQueryString({
        org_id: params.org_id,
        status: params.status,
        limit:
          typeof params.limit === "number" && Number.isFinite(params.limit)
            ? Math.floor(params.limit)
            : undefined,
      });
      return requestJson(`/api/v1/comms/rooms${qs}`, {
        method: "GET",
        auth: "owner",
        signal,
      });
    },
    createCommsRoom(body, opts) {
      return requestJson("/api/v1/comms/rooms", {
        method: "POST",
        auth: "owner",
        body,
        csrfToken: opts?.csrfToken,
        signal: opts?.signal,
      });
    },
    async getCommsRoomDetail(roomId, orgId, signal) {
      assertValidDomainId(roomId, "roomId");
      const qs = buildQueryString({ org_id: orgId });
      return requestJson(
        `/api/v1/comms/rooms/${encodeURIComponent(roomId)}${qs}`,
        {
          method: "GET",
          auth: "owner",
          signal,
        },
      );
    },
    async postCommsRoomMessage(roomId, body, opts) {
      assertValidDomainId(roomId, "roomId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/comms/rooms/${encodeURIComponent(roomId)}/messages${qs}`,
        {
          method: "POST",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    async pauseCommsRoom(roomId, orgIdOrOptions) {
      assertValidDomainId(roomId, "roomId");
      const opts =
        typeof orgIdOrOptions === "object" && orgIdOrOptions !== null
          ? orgIdOrOptions
          : { orgId: orgIdOrOptions };
      const qs = buildQueryString({ org_id: opts.orgId });
      return requestJson(
        `/api/v1/comms/rooms/${encodeURIComponent(roomId)}/pause${qs}`,
        {
          method: "POST",
          auth: "owner",
          body: opts.body ?? {},
          csrfToken: opts.csrfToken,
          signal: opts.signal,
        },
      );
    },
    async continueCommsRoom(roomId, orgIdOrOptions) {
      assertValidDomainId(roomId, "roomId");
      const opts =
        typeof orgIdOrOptions === "object" && orgIdOrOptions !== null
          ? orgIdOrOptions
          : { orgId: orgIdOrOptions };
      const qs = buildQueryString({ org_id: opts.orgId });
      return requestJson(
        `/api/v1/comms/rooms/${encodeURIComponent(roomId)}/continue${qs}`,
        {
          method: "POST",
          auth: "owner",
          csrfToken: opts.csrfToken,
          signal: opts.signal,
        },
      );
    },
    async closeCommsRoom(roomId, orgIdOrOptions) {
      assertValidDomainId(roomId, "roomId");
      const opts =
        typeof orgIdOrOptions === "object" && orgIdOrOptions !== null
          ? orgIdOrOptions
          : { orgId: orgIdOrOptions };
      const qs = buildQueryString({ org_id: opts.orgId });
      return requestJson(
        `/api/v1/comms/rooms/${encodeURIComponent(roomId)}/close${qs}`,
        {
          method: "POST",
          auth: "owner",
          csrfToken: opts.csrfToken,
          signal: opts.signal,
        },
      );
    },
    async resolveCommsRoomApproval(roomId, cardId, body, orgIdOrOptions) {
      assertValidDomainId(roomId, "roomId");
      assertValidDomainId(cardId, "cardId");
      const opts =
        typeof orgIdOrOptions === "object" && orgIdOrOptions !== null
          ? orgIdOrOptions
          : { orgId: orgIdOrOptions };
      const qs = buildQueryString({ org_id: opts.orgId });
      return requestJson(
        `/api/v1/comms/rooms/${encodeURIComponent(roomId)}/approvals/${encodeURIComponent(cardId)}/resolve${qs}`,
        {
          method: "POST",
          auth: "owner",
          body,
          csrfToken: opts.csrfToken,
          signal: opts.signal,
        },
      );
    },
    async inviteCommsRoomParticipant(roomId, body, opts) {
      assertValidDomainId(roomId, "roomId");
      const qs = buildQueryString({ org_id: opts?.orgId });
      return requestJson(
        `/api/v1/comms/rooms/${encodeURIComponent(roomId)}/participants${qs}`,
        {
          method: "POST",
          auth: "owner",
          body,
          csrfToken: opts?.csrfToken,
          signal: opts?.signal,
        },
      );
    },
    commsEventsStreamUrl(orgId) {
      const qs = buildQueryString({ org_id: orgId });
      return `${baseUrl}/api/v1/comms/events/stream${qs}`;
    },
    openCommsEventsStream(streamOpts) {
      return openSseStream<components["schemas"]["CommsStreamEvent"]>({
        buildUrl: () => {
          const qs = buildQueryString({ org_id: streamOpts.orgId });
          return `${baseUrl}/api/v1/comms/events/stream${qs}`;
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
