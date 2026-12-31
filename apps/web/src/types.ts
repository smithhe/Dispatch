import type { components } from "./api/generated/schema";

export type TicketStage = components["schemas"]["TicketStage"];
export type TicketKind = components["schemas"]["TicketKind"];
export type BlockerState = components["schemas"]["BlockerState"];
export type BlockerInput = components["schemas"]["BlockerInput"];
export type RuntimeKind = components["schemas"]["RuntimeKind"];
export type ObjectStoreBackend = components["schemas"]["ObjectStoreBackend"];
export type ExecutionGuardrails = components["schemas"]["ExecutionGuardrails"];
export type ProjectGuardrails = components["schemas"]["ProjectGuardrails"];
export type ProjectUsage = components["schemas"]["ProjectUsage"];
export type ProjectGuardrailStatus = components["schemas"]["ProjectGuardrailStatus"];
export type ExecutionOutcome = components["schemas"]["ExecutionOutcome"];
export type StopScope = components["schemas"]["StopScope"];
export type ApiMetaResponse = components["schemas"]["MetaResponse"];

export type BoardLayoutMode = components["schemas"]["BoardLayoutMode"];
export type SavedViewFilters = components["schemas"]["SavedViewFilters"];
export type SavedViewItem = components["schemas"]["SavedViewItem"];
export type SavedViewListResponse = components["schemas"]["SavedViewListResponse"];
export type CreateSavedViewRequest = components["schemas"]["CreateSavedViewRequest"];

export type DashboardResponse = components["schemas"]["DashboardResponse"];
export type DashboardAttentionSummary = components["schemas"]["DashboardAttentionSummary"];
export type AttentionItem = components["schemas"]["AttentionItem"];
export type AgentPulseSummary = components["schemas"]["AgentPulseSummary"];
export type RuntimePulseSummary = components["schemas"]["RuntimePulseSummary"];
export type LiveActivityKind = components["schemas"]["LiveActivityKind"];
export type LiveActivitySummary = components["schemas"]["LiveActivitySummary"];
export type ActiveExecutionSummary = components["schemas"]["ActiveExecutionSummary"];
export type DashboardProjectSummary = components["schemas"]["DashboardProjectSummary"];
export type OwnerProductSummary = components["schemas"]["OwnerProductSummary"];
export type OwnerAgentSummary = components["schemas"]["OwnerAgentSummary"];
export type StageCount = components["schemas"]["StageCount"];

export type OwnerTicketSummary = components["schemas"]["OwnerTicketSummary"];
export type TicketListResponse = components["schemas"]["TicketListResponse"];
export type OwnerTicketDetailResponse = components["schemas"]["OwnerTicketDetailResponse"];
export type CreateTicketRequest = components["schemas"]["CreateTicketRequest"];
export type UpdateTicketRequest = components["schemas"]["UpdateTicketRequest"];
export type TransitionTicketStageRequest =
  components["schemas"]["TransitionTicketStageRequest"];
export type StopTicketRequest = components["schemas"]["StopTicketRequest"];
export type StopTicketResponse = components["schemas"]["StopTicketResponse"];
export type WorkspaceSearchResponse =
  components["schemas"]["WorkspaceSearchResponse"];
export type OwnerMeResponse = components["schemas"]["OwnerMeResponse"];

export type ActionType = components["schemas"]["ActionType"];
export type EnvironmentTier = components["schemas"]["EnvironmentTier"];
export type TargetEnvironment = components["schemas"]["TargetEnvironment"];
export type TerminalOutcome = components["schemas"]["TerminalOutcome"];

export type InboxStatusFilter = components["schemas"]["InboxStatusFilter"];
export type InboxCardStatus = components["schemas"]["InboxCardStatus"];
export type OwnerDecisionCardKind =
  components["schemas"]["OwnerDecisionCardKind"];
export type InboxResolutionAction =
  components["schemas"]["InboxResolutionAction"];
export type InboxEvidenceItem = components["schemas"]["InboxEvidenceItem"];
export type InboxResolutionSummary =
  components["schemas"]["InboxResolutionSummary"];
export type InboxCardItem = components["schemas"]["InboxCardItem"];
export type InboxListResponse = components["schemas"]["InboxListResponse"];
export type ResolveInboxCardRequest =
  components["schemas"]["ResolveInboxCardRequest"];
export type ResolveInboxCardResponse =
  components["schemas"]["ResolveInboxCardResponse"];
export type ResolveChatApprovalRequest =
  components["schemas"]["ResolveChatApprovalRequest"];
export type ResolveChatApprovalResponse =
  components["schemas"]["ResolveChatApprovalResponse"];

export type OwnerAgentStatus = components["schemas"]["OwnerAgentStatus"];
export type ChatAutonomyMode = components["schemas"]["ChatAutonomyMode"];
export type CreateAgentRequest = components["schemas"]["CreateAgentRequest"];
export type AgentWorkerTokenMetadata =
  components["schemas"]["AgentWorkerTokenMetadata"];
export type OwnerTeamItem = components["schemas"]["OwnerTeamItem"];
export type UpdateTeamRequest = components["schemas"]["UpdateTeamRequest"];
export type OwnerAgentDetail = components["schemas"]["OwnerAgentDetail"];
export type AgentsTeamsResponse = components["schemas"]["AgentsTeamsResponse"];
export type UpdateAgentConfigRequest =
  components["schemas"]["UpdateAgentConfigRequest"];
export type RotateAgentTokenRequest =
  components["schemas"]["RotateAgentTokenRequest"];
export type RotateAgentTokenResponse =
  components["schemas"]["RotateAgentTokenResponse"];
export type RosterChangeAction = components["schemas"]["RosterChangeAction"];
export type CreateRosterRequest = components["schemas"]["CreateRosterRequest"];
export type CreateRosterRequestResponse =
  components["schemas"]["CreateRosterRequestResponse"];

export type OwnerProjectStatus = components["schemas"]["OwnerProjectStatus"];
export type PolicyScopeSummary = components["schemas"]["PolicyScopeSummary"];
export type OwnerProjectDetail = components["schemas"]["OwnerProjectDetail"];
export type ProjectListResponse = components["schemas"]["ProjectListResponse"];
export type CreateProjectRequest = components["schemas"]["CreateProjectRequest"];
export type StopProjectRequest = components["schemas"]["StopProjectRequest"];
export type StopProjectResponse = components["schemas"]["StopProjectResponse"];
export type OwnerRoutineItem = components["schemas"]["OwnerRoutineItem"];
export type RoutineListResponse = components["schemas"]["RoutineListResponse"];
export type CreateRoutineRequest =
  components["schemas"]["CreateRoutineRequest"];
export type UpdateRoutineRequest =
  components["schemas"]["UpdateRoutineRequest"];

export type ProductStatus = components["schemas"]["ProductStatus"];
export type OwnerProductDetail = components["schemas"]["OwnerProductDetail"];
export type ProductListResponse = components["schemas"]["ProductListResponse"];
export type CreateProductRequest = components["schemas"]["CreateProductRequest"];
export type UpdateProductRequest = components["schemas"]["UpdateProductRequest"];
export type UpdateProductPolicyRequest =
  components["schemas"]["UpdateProductPolicyRequest"];
export type LinearStageMappingEntry =
  components["schemas"]["LinearStageMappingEntry"];
export type TeamLinearMappingsItem =
  components["schemas"]["TeamLinearMappingsItem"];
export type OwnerSettingsResponse =
  components["schemas"]["OwnerSettingsResponse"];
export type UpdateLinearMappingsRequest =
  components["schemas"]["UpdateLinearMappingsRequest"];

export type RuntimeProviderStatus =
  components["schemas"]["RuntimeProviderStatus"];
export type RuntimeProviderCapabilities =
  components["schemas"]["RuntimeProviderCapabilities"];
export type ProviderAuthSessionState =
  components["schemas"]["ProviderAuthSessionState"];
export type ProviderAuthSessionSnapshot =
  components["schemas"]["ProviderAuthSessionSnapshot"];
export type RuntimeProviderItem = components["schemas"]["RuntimeProviderItem"];
export type RuntimeProvidersListResponse =
  components["schemas"]["RuntimeProvidersListResponse"];
export type UpdateRuntimeProviderRequest =
  components["schemas"]["UpdateRuntimeProviderRequest"];
export type SubmitProviderAuthCodeRequest =
  components["schemas"]["SubmitProviderAuthCodeRequest"];
export type ProviderAuthStatusResponse =
  components["schemas"]["ProviderAuthStatusResponse"];

export type HostKind = components["schemas"]["HostKind"];
export type HostConnectionStatus =
  components["schemas"]["HostConnectionStatus"];
export type InstalledRuntimesSummary =
  components["schemas"]["InstalledRuntimesSummary"];
export type HostItem = components["schemas"]["HostItem"];
export type HostsListResponse = components["schemas"]["HostsListResponse"];
export type CreateHostPairingTokenRequest =
  components["schemas"]["CreateHostPairingTokenRequest"];
export type CreateHostPairingTokenResponse =
  components["schemas"]["CreateHostPairingTokenResponse"];
export type UpdateHostRequest = components["schemas"]["UpdateHostRequest"];
export type RenameHostRequest = UpdateHostRequest;
export type UnlinkHostResponse = components["schemas"]["UnlinkHostResponse"];
export type AgentHarnessAuthStatus =
  components["schemas"]["AgentHarnessAuthStatus"];
export type AgentHarnessAuthItem =
  components["schemas"]["AgentHarnessAuthItem"];
export type UpdateAgentHarnessAuthRequest =
  components["schemas"]["UpdateAgentHarnessAuthRequest"];
export type AgentAuthStatusResponse =
  components["schemas"]["AgentAuthStatusResponse"];

export type AiChatRole = components["schemas"]["AiChatRole"];
export type WorkspaceAiHistoryTurn =
  components["schemas"]["WorkspaceAiHistoryTurn"];
export type WorkspaceAiContextHint =
  components["schemas"]["WorkspaceAiContextHint"];
export type WorkspaceAiChatRequest =
  components["schemas"]["WorkspaceAiChatRequest"];
export type WorkspaceAiChatStatus =
  components["schemas"]["WorkspaceAiChatStatus"];
export type WorkspaceAiChatResponse =
  components["schemas"]["WorkspaceAiChatResponse"];

export type ChatScopeKind = components["schemas"]["ChatScopeKind"];
export type ChatSessionStatus = components["schemas"]["ChatSessionStatus"];
export type ChatMessageRole = components["schemas"]["ChatMessageRole"];
export type ChatMessageStatus = components["schemas"]["ChatMessageStatus"];
export type AgentChatSessionSummary =
  components["schemas"]["AgentChatSessionSummary"];
export type AgentChatMessageItem =
  components["schemas"]["AgentChatMessageItem"];
export type ChatSessionListResponse =
  components["schemas"]["ChatSessionListResponse"];
export type CreateChatSessionRequest =
  components["schemas"]["CreateChatSessionRequest"];
export type AgentChatSessionDetailResponse =
  components["schemas"]["AgentChatSessionDetailResponse"];
export type UpdateChatSessionRequest =
  components["schemas"]["UpdateChatSessionRequest"];
export type PostChatMessageRequest =
  components["schemas"]["PostChatMessageRequest"];
export type PostChatMessageResponse =
  components["schemas"]["PostChatMessageResponse"];
export type ChatTurnMode = components["schemas"]["ChatTurnMode"];
export type ChatTurnStatus = components["schemas"]["ChatTurnStatus"];
export type ChatTurnEventKind = components["schemas"]["ChatTurnEventKind"];
export type HarnessCapabilities = components["schemas"]["HarnessCapabilities"];
export type HarnessProviderDescriptor =
  components["schemas"]["HarnessProviderDescriptor"];
export type ChatProvidersResponse =
  components["schemas"]["ChatProvidersResponse"];
export type AgentChatTurnItem = components["schemas"]["AgentChatTurnItem"];
export type ChatTurnListResponse =
  components["schemas"]["ChatTurnListResponse"];
export type CreateChatTurnRequest =
  components["schemas"]["CreateChatTurnRequest"];
export type CreateChatTurnResponse =
  components["schemas"]["CreateChatTurnResponse"];
export type InterruptChatTurnRequest =
  components["schemas"]["InterruptChatTurnRequest"];
export type InterruptChatTurnResponse =
  components["schemas"]["InterruptChatTurnResponse"];
export type SteerChatTurnRequest =
  components["schemas"]["SteerChatTurnRequest"];
export type SteerChatTurnResponse =
  components["schemas"]["SteerChatTurnResponse"];
export type AgentChatEventItem = components["schemas"]["AgentChatEventItem"];
export type ChatEventsListResponse =
  components["schemas"]["ChatEventsListResponse"];
export type MarkChatSessionReadRequest =
  components["schemas"]["MarkChatSessionReadRequest"];
export type MarkChatSessionReadResponse =
  components["schemas"]["MarkChatSessionReadResponse"];
export type ChatTurnDiffResponse =
  components["schemas"]["ChatTurnDiffResponse"];
export type RollbackChatCheckpointResponse =
  components["schemas"]["RollbackChatCheckpointResponse"];
export type OrgChatStreamEvent = components["schemas"]["OrgChatStreamEvent"];
export type ChatContextUsage = components["schemas"]["ChatContextUsage"];
export type ChatSubAgentStatus = components["schemas"]["ChatSubAgentStatus"];
export type ChatSubAgentItem = components["schemas"]["ChatSubAgentItem"];
export type ChatSlashCommandSummary =
  components["schemas"]["ChatSlashCommandSummary"];
export type ChatSkillSource = components["schemas"]["ChatSkillSource"];
export type ChatSkillSummary = components["schemas"]["ChatSkillSummary"];
export type ChatSkillsCatalogResponse =
  components["schemas"]["ChatSkillsCatalogResponse"];
export type CompactChatSessionResponse =
  components["schemas"]["CompactChatSessionResponse"];
export type AgentModelOptionChoice =
  components["schemas"]["AgentModelOptionChoice"];
export type AgentModelCapabilityOption =
  components["schemas"]["AgentModelCapabilityOption"];
export type AgentModelOption = components["schemas"]["AgentModelOption"];
export type AgentModelsStatus = components["schemas"]["AgentModelsStatus"];
export type AgentModelsResponse = components["schemas"]["AgentModelsResponse"];
export type OrgRuntimeModelPolicyItem =
  components["schemas"]["OrgRuntimeModelPolicyItem"];
export type ModelPolicyResponse = components["schemas"]["ModelPolicyResponse"];
export type UpdateModelPolicyRequest =
  components["schemas"]["UpdateModelPolicyRequest"];

export type CommsRoomKind = components["schemas"]["CommsRoomKind"];
export type CommsRoomStatus = components["schemas"]["CommsRoomStatus"];
export type CommsMessageSenderKind =
  components["schemas"]["CommsMessageSenderKind"];
export type CommsTurnStatus = components["schemas"]["CommsTurnStatus"];
export type CommsParticipantSummary =
  components["schemas"]["CommsParticipantSummary"];
export type CommsParticipantItem =
  components["schemas"]["CommsParticipantItem"];
export type CommsRoomSummary = components["schemas"]["CommsRoomSummary"];
export type CommsRoomListResponse =
  components["schemas"]["CommsRoomListResponse"];
export type CommsMessageItem = components["schemas"]["CommsMessageItem"];
export type CommsTurnItem = components["schemas"]["CommsTurnItem"];
export type CommsEventItem = components["schemas"]["CommsEventItem"];
export type CommsRoomDetailResponse =
  components["schemas"]["CommsRoomDetailResponse"];
export type CreateCommsRoomRequest =
  components["schemas"]["CreateCommsRoomRequest"];
export type PostCommsMessageRequest =
  components["schemas"]["PostCommsMessageRequest"];
export type PostCommsMessageResponse =
  components["schemas"]["PostCommsMessageResponse"];
export type PauseCommsRoomRequest =
  components["schemas"]["PauseCommsRoomRequest"];
export type ResolveCommsApprovalRequest =
  components["schemas"]["ResolveCommsApprovalRequest"];
export type ResolveCommsApprovalResponse =
  components["schemas"]["ResolveCommsApprovalResponse"];
export type InviteCommsParticipantRequest =
  components["schemas"]["InviteCommsParticipantRequest"];
export type CommsRoomActionResponse =
  components["schemas"]["CommsRoomActionResponse"];
export type CommsStreamEvent = components["schemas"]["CommsStreamEvent"];

export type AgentQuestionItem = components["schemas"]["AgentQuestionItem"];
export type AgentQuestionPrompt = components["schemas"]["AgentQuestionPrompt"];
export type AgentQuestionOption = components["schemas"]["AgentQuestionOption"];
export type AgentQuestionAnswer = components["schemas"]["AgentQuestionAnswer"];
export type AgentQuestionStatus = components["schemas"]["AgentQuestionStatus"];
export type AgentQuestionSourceKind =
  components["schemas"]["AgentQuestionSourceKind"];
export type AnswerAgentQuestionRequest =
  components["schemas"]["AnswerAgentQuestionRequest"];

export const ALL_ACTION_TYPES: readonly ActionType[] = [
  "read_repo",
  "create_branch",
  "push_code",
  "open_pull_request",
  "comment_pull_request",
  "merge_pull_request",
  "run_tests",
  "deploy_staging",
  "deploy_production",
  "modify_infrastructure",
  "manage_tickets",
];

export const ALL_RUNTIMES: readonly RuntimeKind[] = [
  "antigravity",
  "codex",
  "cursor_cloud",
];

/**
 * Forward-compatible string union preserving autocomplete for known OpenAPI enum
 * variants while allowing additive values from newer servers without breaking older clients.
 */
export type ExtensibleEnum<T extends string> = T | (string & {});

export type ServerMeta = Omit<
  ApiMetaResponse,
  "stages" | "runtimes" | "object_store_backend"
> & {
  stages: ExtensibleEnum<TicketStage>[];
  runtimes: ExtensibleEnum<RuntimeKind>[];
  object_store_backend: ExtensibleEnum<ObjectStoreBackend>;
};

export type NavSection =
  | "dashboard"
  | "board"
  | "chat"
  | "comms"
  | "inbox"
  | "agents"
  | "routines"
  | "projects"
  | "products"
  | "settings";

export interface BoardColumnSpec {
  id: TicketStage;
  label: string;
  highlighted?: boolean;
  emptyHint: string;
}

export const BOARD_COLUMNS: readonly BoardColumnSpec[] = [
  {
    id: "backlog",
    label: "Backlog",
    emptyHint: "Drafts and unscheduled items stay inactive.",
  },
  {
    id: "ready",
    label: "Ready",
    emptyHint: "Explicit assignment or delegation starts work.",
  },
  {
    id: "blocked",
    label: "Blocked",
    highlighted: true,
    emptyHint: "Dedicated synced column with prior-stage memory.",
  },
  {
    id: "in_progress",
    label: "In Progress",
    emptyHint: "Active agent runs appear here with live status.",
  },
  {
    id: "in_review",
    label: "In Review",
    emptyHint: "Open PRs awaiting checks and review verdicts.",
  },
  {
    id: "done",
    label: "Done",
    emptyHint: "Requires merged PR and agreed verification.",
  },
];

export interface BoardFilterState {
  productId: string;
  projectId: string;
  stage: TicketStage | "";
  agentId: string;
  kind: TicketKind | "";
  blockedOnly: boolean;
  includeCompleted: boolean;
  q: string;
}

export const EMPTY_BOARD_FILTERS: BoardFilterState = {
  productId: "",
  projectId: "",
  stage: "",
  agentId: "",
  kind: "",
  blockedOnly: false,
  includeCompleted: false,
  q: "",
};
