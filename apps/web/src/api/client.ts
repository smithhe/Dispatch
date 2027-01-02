import type { components, paths } from "./generated/schema";
import { ApiError, isTransientError, type ErrorResponse } from "./errors";
import {
  CREDENTIAL_ID_PATTERN,
  CSRF_HEADER_NAME,
  HEADER_TOKEN_PATTERN,
  SAVED_VIEW_ID_PATTERN,
  createHttpTransport,
  type ApiClientOptions,
  type MutationRequestOptions,
  type TokenProvider,
} from "./http";
import { createSseParser, type ParsedSseFrame } from "./sse/parser";
import {
  createSseStreamOpener,
  type ChatStreamState,
  type ChatStreamSubscription,
} from "./sse/stream";
import { createAgentsDomain, type AgentsDomainClient } from "./domains/agents";
import { createAuthDomain, type AuthDomainClient } from "./domains/auth";
import {
  createChatDomain,
  type ChatDomainClient,
  type ChatSessionListParams,
  type ChatSessionStreamOptions,
  type GetChatSessionOptions,
  type GlobalChatStreamOptions,
} from "./domains/chat";
import {
  createChatTurnsDomain,
  type ChatTurnsDomainClient,
  type ListChatEventsParams,
  type ListChatTurnsOptions,
} from "./domains/chatTurns";
import {
  createCommsDomain,
  type CommsDomainClient,
  type CommsEventsStreamOptions,
  type CommsRoomListParams,
} from "./domains/comms";
import { createHostsDomain, type HostsDomainClient } from "./domains/hosts";
import {
  createInboxDomain,
  type InboxDomainClient,
  type InboxListParams,
} from "./domains/inbox";
import {
  createProductsDomain,
  type ProductsDomainClient,
} from "./domains/products";
import {
  createProjectsDomain,
  type ProjectListParams,
  type ProjectsDomainClient,
} from "./domains/projects";
import {
  createProvidersDomain,
  type ProvidersDomainClient,
} from "./domains/providers";
import {
  createTicketsDomain,
  type TicketListParams,
  type TicketsDomainClient,
  type WorkspaceSearchParams,
} from "./domains/tickets";

export type {
  ApiClientOptions,
  ChatSessionListParams,
  ChatSessionStreamOptions,
  ChatStreamState,
  ChatStreamSubscription,
  CommsEventsStreamOptions,
  CommsRoomListParams,
  ErrorResponse,
  GetChatSessionOptions,
  GlobalChatStreamOptions,
  InboxListParams,
  ListChatEventsParams,
  ListChatTurnsOptions,
  MutationRequestOptions,
  ParsedSseFrame,
  ProjectListParams,
  TicketListParams,
  TokenProvider,
  WorkspaceSearchParams,
  components,
  paths,
};

export {
  ApiError,
  CREDENTIAL_ID_PATTERN,
  CSRF_HEADER_NAME,
  HEADER_TOKEN_PATTERN,
  SAVED_VIEW_ID_PATTERN,
  createSseParser,
  isTransientError,
};

export interface DispatchApiClient
  extends AuthDomainClient,
    TicketsDomainClient,
    InboxDomainClient,
    AgentsDomainClient,
    ProjectsDomainClient,
    ProductsDomainClient,
    ProvidersDomainClient,
    HostsDomainClient,
    ChatDomainClient,
    ChatTurnsDomainClient,
    CommsDomainClient {}

export function createApiClient(
  options: ApiClientOptions = {},
): DispatchApiClient {
  const http = createHttpTransport(options);
  const openSseStream = createSseStreamOpener(http);

  return {
    ...createAuthDomain(http),
    ...createTicketsDomain(http),
    ...createInboxDomain(http),
    ...createAgentsDomain(http),
    ...createProjectsDomain(http),
    ...createProductsDomain(http),
    ...createProvidersDomain(http),
    ...createHostsDomain(http),
    ...createChatDomain(http, openSseStream),
    ...createChatTurnsDomain(http),
    ...createCommsDomain(http, openSseStream),
  } satisfies DispatchApiClient;
}
