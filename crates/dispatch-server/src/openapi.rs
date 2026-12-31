//! OpenAPI v3.1 specification definition and deterministic JSON renderer for `dispatch-server`.

use std::collections::BTreeMap;

use dispatch_core::{
    ActionType, AgentId, BlockerState, ChatAutonomyMode, ChatMessageId, ChatMessageRole,
    ChatMessageStatus, ChatScopeKind, ChatSessionId, ChatSessionStatus, ChatTurnEventKind,
    ChatTurnId, ChatTurnMode, ChatTurnStatus, CommsMessageSenderKind, CommsRoomKind,
    CommsRoomStatus, CommsTurnStatus, CredentialId, DecisionCardId, EffectiveChatAutonomy,
    EnvironmentTier, ExecutionGuardrails, ExecutionId, ExecutionOutcome, GitCommitSha, HostId,
    ObjectStoreBackend, OrgId, PolicyScope, ProductId, ProductStatus, ProjectGuardrailStatus,
    ProjectGuardrails, ProjectId, ProjectLimitExceeded, ProjectScope, ProjectUsage, RepoIdentifier,
    RoomId, RoomMessageId, RoomTurnId, RuntimeKind, Sha256Digest, StopScope, SubtaskScope,
    TargetEnvironment, TeamId, TerminalOutcome, TicketId, TicketKind, TicketStage,
};
use serde_json::{Map, Value};
use utoipa::openapi::security::{ApiKey, ApiKeyValue, HttpAuthScheme, HttpBuilder, SecurityScheme};
use utoipa::{Modify, OpenApi};

use crate::auth::handlers::{
    CsrfTokenResponse, DesktopExchangeRequest, DesktopExchangeResponse, DesktopOwnerSummary,
    DesktopStartResponse, IssueWorkerTokenRequest, IssueWorkerTokenResponse, LogoutResponse,
    OwnerMeResponse, RevokeWorkerTokenResponse, WorkerMeResponse,
};
use crate::auth::{CSRF_HEADER_NAME, ErrorResponse, SESSION_COOKIE_NAME, SessionKind};
use crate::db::{BoardLayoutMode, SavedViewFilters};
use crate::hosts::{
    AgentAuthStatusResponse, AgentHarnessAuthItem, AgentHarnessAuthStatus,
    AgentModelCapabilityOption, AgentModelOption, AgentModelOptionChoice, AgentModelsResponse,
    AgentModelsStatus, CreateHostPairingTokenRequest, CreateHostPairingTokenResponse,
    HostConnectionStatus, HostItem, HostKind, HostsListResponse, InstalledRuntimesSummary,
    LinkHostRequest, LinkHostResponse, ModelPolicyResponse, OrgRuntimeModelPolicyItem,
    UnlinkHostResponse, UpdateAgentHarnessAuthRequest, UpdateHostRequest, UpdateModelPolicyRequest,
};
use crate::owner::comms_types::{
    CommsEventItem, CommsMessageItem, CommsParticipantItem, CommsParticipantSummary,
    CommsRoomActionResponse, CommsRoomDetailResponse, CommsRoomListResponse, CommsRoomSummary,
    CommsStreamEvent, CommsTurnItem, CreateCommsRoomRequest, InviteCommsParticipantRequest,
    PauseCommsRoomRequest, PostCommsMessageRequest, PostCommsMessageResponse,
    ResolveCommsApprovalRequest, ResolveCommsApprovalResponse, UpdateTeamRequest,
    WorkerCloseCommsRoomRequest, WorkerEscalateCommsRoomRequest, WorkerEscalateCommsRoomResponse,
    WorkerOpenCommsRoomRequest, WorkerOpenCommsRoomResponse, WorkerReachableAgentItem,
    WorkerReachableAgentsResponse,
};
use crate::owner::providers::{
    ProviderAuthStatusResponse, RuntimeProviderCapabilities, RuntimeProviderItem,
    RuntimeProviderStatus, RuntimeProvidersListResponse, SubmitProviderAuthCodeRequest,
    UpdateRuntimeProviderRequest,
};
use crate::owner::types::{
    ActiveExecutionSummary, AgentChatEventItem, AgentChatMessageItem,
    AgentChatSessionDetailResponse, AgentChatSessionSummary, AgentChatTurnItem, AgentPresenceState,
    AgentPulseSummary, AgentQuestionAnswer, AgentQuestionItem, AgentQuestionOption,
    AgentQuestionPrompt, AgentQuestionSourceKind, AgentQuestionStatus, AgentWorkerTokenMetadata,
    AgentsTeamsResponse, AiChatRole, AnswerAgentQuestionRequest, AttentionItem, AttentionItemKind,
    AttentionSeverity, BlockerInput, ChatContextUsage, ChatEventsListResponse,
    ChatProvidersResponse, ChatSessionListResponse, ChatSkillSource, ChatSkillSummary,
    ChatSkillsCatalogResponse, ChatSlashCommandSummary, ChatSubAgentItem, ChatSubAgentStatus,
    ChatTurnDiffResponse, ChatTurnListResponse, CompactChatSessionResponse, CreateAgentRequest,
    CreateChatSessionRequest, CreateChatTurnRequest, CreateChatTurnResponse, CreateProductRequest,
    CreateProjectRequest, CreateRosterRequest, CreateRosterRequestResponse, CreateRoutineRequest,
    CreateSavedViewRequest, CreateTicketRequest, DashboardAttentionSummary,
    DashboardProjectSummary, DashboardResponse, DeleteSavedViewResponse, GuardrailDefaultsSummary,
    InboxCardItem, InboxCardStatus, InboxEvidenceItem, InboxFollowUpQuestion, InboxListResponse,
    InboxResolutionAction, InboxResolutionSummary, InboxStatusFilter, InterruptChatTurnRequest,
    InterruptChatTurnResponse, LinearStageMappingEntry, LiveActivityKind, LiveActivitySummary,
    MarkChatSessionReadRequest, MarkChatSessionReadResponse, OidcSettingsSummary,
    OrgChatStreamEvent, OwnerAgentDetail, OwnerAgentStatus, OwnerAgentSummary,
    OwnerDecisionCardKind, OwnerProductDetail, OwnerProductSummary, OwnerProjectDetail,
    OwnerProjectStatus, OwnerQuestionStatus, OwnerRoutineItem, OwnerSettingsResponse,
    OwnerTeamItem, OwnerTicketDetailResponse, OwnerTicketSummary, PolicyScopeSummary,
    PostChatMessageRequest, PostChatMessageResponse, ProductListResponse, ProjectListResponse,
    ResolveChatApprovalRequest, ResolveChatApprovalResponse, ResolveInboxCardRequest,
    ResolveInboxCardResponse, ResumeProjectResponse, ResumeTicketResponse, ReviewGateStatusKind,
    RollbackChatCheckpointResponse, RosterChangeAction, RotateAgentTokenRequest,
    RotateAgentTokenResponse, RoutineListResponse, RuntimePulseSummary, SavedViewItem,
    SavedViewListResponse, SearchAgentHit, SearchProductHit, SearchProjectHit, SearchTicketHit,
    StageCount, SteerChatTurnRequest, SteerChatTurnResponse, StopProjectRequest,
    StopProjectResponse, StopTicketRequest, StopTicketResponse, TeamLinearMappingsItem,
    TicketExecutionItem, TicketListResponse, TicketPendingQuestionItem, TicketReviewGateItem,
    TicketStopControlItem, TransitionTicketStageRequest, UpdateAgentConfigRequest,
    UpdateChatSessionRequest, UpdateLinearMappingsRequest, UpdateProductPolicyRequest,
    UpdateProductRequest, UpdateRoutineRequest, UpdateTicketRequest,
    WorkerAgentQuestionOptionInput, WorkerAgentQuestionPromptInput,
    WorkerCreateAgentQuestionRequest, WorkerCreateAgentQuestionResponse, WorkspaceAiChatRequest,
    WorkspaceAiChatResponse, WorkspaceAiChatStatus, WorkspaceAiContextHint, WorkspaceAiHistoryTurn,
    WorkspaceSearchResponse, WritingPipelineStatusSummary,
};
use crate::runtime::{
    HarnessCapabilities, HarnessProviderDescriptor, ProviderAuthSessionSnapshot,
    ProviderAuthSessionState,
};
use crate::worker::types::{
    WorkerArtifactCategory, WorkerArtifactEncoding, WorkerArtifactRetentionClass,
    WorkerAskQuestionRequest, WorkerAskQuestionResponse, WorkerConsultAgentRequest,
    WorkerConsultAgentResponse, WorkerCreateChildTicketRequest, WorkerCreateChildTicketResponse,
    WorkerDirectives, WorkerPendingQuestionStatus, WorkerPendingQuestionSummary,
    WorkerProgressRequest, WorkerProgressResponse, WorkerProjectStatus, WorkerProjectSummary,
    WorkerReportPullRequestRequest, WorkerReportPullRequestResponse, WorkerReviewGateStatus,
    WorkerStopDirective, WorkerTaskContextResponse, WorkerTicketSummary,
    WorkerUploadArtifactRequest, WorkerUploadArtifactResponse,
};
use crate::{HealthResponse, MetaResponse};

/// OpenAPI v3.1 contract for the Dispatch HTTP API.
#[derive(OpenApi)]
#[openapi(
    info(
        title = "Dispatch API",
        version = env!("CARGO_PKG_VERSION"),
        description = "HTTP API contract for the Dispatch orchestration server.",
        license(name = "MIT")
    ),
    paths(
        crate::healthz,
        crate::meta,
        crate::auth::handlers::web_login,
        crate::auth::handlers::web_callback,
        crate::auth::handlers::desktop_start,
        crate::auth::handlers::desktop_exchange,
        crate::auth::handlers::auth_me,
        crate::auth::handlers::auth_csrf,
        crate::auth::handlers::auth_logout,
        crate::auth::handlers::issue_worker_token,
        crate::auth::handlers::revoke_worker_token,
        crate::owner::handlers::get_dashboard,
        crate::owner::handlers::list_tickets,
        crate::owner::handlers::create_ticket,
        crate::owner::handlers::get_ticket_detail,
        crate::owner::handlers::update_ticket,
        crate::owner::handlers::transition_ticket_stage,
        crate::owner::handlers::stop_ticket,
        crate::owner::handlers::resume_ticket,
        crate::owner::handlers::search_workspace,
        crate::owner::handlers::list_saved_views,
        crate::owner::handlers::create_saved_view,
        crate::owner::handlers::delete_saved_view,
        crate::owner::handlers::list_inbox,
        crate::owner::handlers::resolve_inbox_card,
        crate::owner::questions::answer_agent_question,
        crate::owner::questions::dismiss_agent_question,
        crate::owner::handlers::list_agents_and_teams,
        crate::owner::handlers::create_agent,
        crate::owner::handlers::update_agent_config,
        crate::owner::handlers::rotate_agent_token,
        crate::owner::handlers::create_roster_request,
        crate::owner::comms_handlers::update_team,
        crate::owner::comms_handlers::list_comms_rooms,
        crate::owner::comms_handlers::create_comms_room,
        crate::owner::comms_handlers::get_comms_room,
        crate::owner::comms_handlers::stream_comms_events,
        crate::owner::comms_handlers::post_owner_comms_message,
        crate::owner::comms_handlers::pause_comms_room,
        crate::owner::comms_handlers::continue_comms_room,
        crate::owner::comms_handlers::close_comms_room,
        crate::owner::comms_handlers::invite_owner_comms_participant,
        crate::owner::comms_handlers::resolve_comms_approval,
        crate::owner::handlers::list_projects,
        crate::owner::handlers::create_project,
        crate::owner::handlers::stop_project,
        crate::owner::handlers::resume_project,
        crate::owner::handlers::list_routines,
        crate::owner::handlers::create_routine,
        crate::owner::handlers::update_routine,
        crate::owner::handlers::list_products,
        crate::owner::handlers::create_product,
        crate::owner::handlers::update_product,
        crate::owner::handlers::update_product_policy,
        crate::owner::handlers::get_settings,
        crate::owner::handlers::update_linear_mappings,
        crate::hosts::get_model_policy,
        crate::hosts::update_model_policy,
        crate::owner::handlers::list_providers,
        crate::owner::handlers::update_provider,
        crate::owner::handlers::start_provider_auth,
        crate::owner::handlers::get_provider_auth_status,
        crate::owner::handlers::submit_provider_auth_code,
        crate::owner::handlers::cancel_provider_auth,
        crate::owner::handlers::test_provider,
        crate::owner::handlers::delete_provider_credentials,
        crate::hosts::list_hosts,
        crate::hosts::create_host_pairing_token,
        crate::hosts::link_host,
        crate::hosts::ws_host_tunnel,
        crate::hosts::rename_host,
        crate::hosts::unlink_host,
        crate::hosts::get_agent_auth,
        crate::hosts::update_agent_auth,
        crate::hosts::start_agent_auth,
        crate::hosts::get_agent_auth_status,
        crate::hosts::submit_agent_auth_code,
        crate::hosts::cancel_agent_auth,
        crate::hosts::test_agent_auth,
        crate::hosts::sign_out_agent_auth,
        crate::hosts::list_agent_models,
        crate::owner::handlers::workspace_ai_chat,
        crate::owner::handlers::list_chat_sessions,
        crate::owner::handlers::create_chat_session,
        crate::owner::handlers::get_chat_session,
        crate::owner::handlers::update_chat_session,
        crate::owner::handlers::post_chat_message,
        crate::owner::handlers::list_chat_providers,
        crate::owner::handlers::list_chat_skills,
        crate::owner::handlers::stream_org_chat_events,
        crate::owner::handlers::compact_chat_session,
        crate::owner::handlers::create_chat_turn,
        crate::owner::handlers::list_chat_turns,
        crate::owner::handlers::interrupt_chat_turn,
        crate::owner::handlers::steer_chat_turn,
        crate::owner::handlers::resolve_chat_approval,
        crate::owner::handlers::get_chat_turn_diff,
        crate::owner::handlers::rollback_chat_checkpoint,
        crate::owner::handlers::list_chat_events,
        crate::owner::handlers::stream_chat_session_events,
        crate::owner::handlers::ws_chat_session_events,
        crate::owner::handlers::mark_chat_session_read,
        crate::auth::handlers::worker_me,
        crate::worker::handlers::get_task_context,
        crate::worker::handlers::report_progress,
        crate::worker::handlers::ask_question,
        crate::worker::handlers::consult_agent,
        crate::worker::handlers::create_child_ticket,
        crate::worker::handlers::upload_artifact,
        crate::worker::handlers::report_pull_request,
        crate::owner::comms_handlers::worker_list_reachable_agents,
        crate::owner::comms_handlers::worker_open_comms_room,
        crate::owner::comms_handlers::worker_post_comms_message,
        crate::owner::comms_handlers::worker_invite_comms_participant,
        crate::owner::comms_handlers::worker_escalate_comms_room,
        crate::owner::comms_handlers::worker_close_comms_room,
        crate::owner::questions::worker_create_agent_question
    ),
    components(
        schemas(
            HealthResponse,
            MetaResponse,
            TicketStage,
            TicketKind,
            BlockerState,
            RuntimeKind,
            ObjectStoreBackend,
            ExecutionGuardrails,
            ProjectGuardrails,
            ProjectUsage,
            ProjectLimitExceeded,
            ProjectGuardrailStatus,
            ExecutionOutcome,
            TerminalOutcome,
            StopScope,
            ActionType,
            EnvironmentTier,
            TargetEnvironment,
            RepoIdentifier,
            PolicyScope,
            ProjectScope,
            SubtaskScope,
            OrgId,
            TeamId,
            ProductId,
            ProductStatus,
            ProjectId,
            TicketId,
            ExecutionId,
            DecisionCardId,
            AgentId,
            ChatSessionId,
            ChatMessageId,
            ChatTurnId,
            RoomId,
            RoomMessageId,
            RoomTurnId,
            CommsRoomKind,
            CommsRoomStatus,
            CommsMessageSenderKind,
            CommsTurnStatus,
            ChatScopeKind,
            ChatSessionStatus,
            ChatMessageRole,
            ChatMessageStatus,
            ChatAutonomyMode,
            EffectiveChatAutonomy,
            ChatTurnMode,
            ChatTurnStatus,
            ChatTurnEventKind,
            HarnessCapabilities,
            HarnessProviderDescriptor,
            HostId,
            CredentialId,
            GitCommitSha,
            Sha256Digest,
            ErrorResponse,
            SessionKind,
            OwnerMeResponse,
            CsrfTokenResponse,
            LogoutResponse,
            DesktopStartResponse,
            DesktopExchangeRequest,
            DesktopOwnerSummary,
            DesktopExchangeResponse,
            IssueWorkerTokenRequest,
            IssueWorkerTokenResponse,
            RevokeWorkerTokenResponse,
            BoardLayoutMode,
            SavedViewFilters,
            OwnerProjectStatus,
            OwnerAgentStatus,
            AgentPresenceState,
            OwnerQuestionStatus,
            StageCount,
            AttentionSeverity,
            AttentionItemKind,
            AttentionItem,
            DashboardAttentionSummary,
            RuntimePulseSummary,
            ActiveExecutionSummary,
            LiveActivityKind,
            LiveActivitySummary,
            AgentPulseSummary,
            DashboardProjectSummary,
            OwnerProductSummary,
            OwnerAgentSummary,
            DashboardResponse,
            OwnerTicketSummary,
            TicketListResponse,
            CreateTicketRequest,
            BlockerInput,
            UpdateTicketRequest,
            TransitionTicketStageRequest,
            StopTicketRequest,
            StopTicketResponse,
            ResumeTicketResponse,
            TicketExecutionItem,
            TicketPendingQuestionItem,
            ReviewGateStatusKind,
            TicketReviewGateItem,
            TicketStopControlItem,
            OwnerTicketDetailResponse,
            SearchTicketHit,
            SearchProjectHit,
            SearchProductHit,
            SearchAgentHit,
            WorkspaceSearchResponse,
            SavedViewItem,
            SavedViewListResponse,
            CreateSavedViewRequest,
            DeleteSavedViewResponse,
            InboxStatusFilter,
            InboxCardStatus,
            OwnerDecisionCardKind,
            InboxResolutionAction,
            InboxEvidenceItem,
            InboxFollowUpQuestion,
            InboxResolutionSummary,
            InboxCardItem,
            InboxListResponse,
            ResolveInboxCardRequest,
            ResolveInboxCardResponse,
            AgentWorkerTokenMetadata,
            OwnerTeamItem,
            OwnerAgentDetail,
            AgentsTeamsResponse,
            CreateAgentRequest,
            UpdateAgentConfigRequest,
            RotateAgentTokenRequest,
            RotateAgentTokenResponse,
            RosterChangeAction,
            CreateRosterRequest,
            CreateRosterRequestResponse,
            PolicyScopeSummary,
            OwnerProjectDetail,
            ProjectListResponse,
            CreateProjectRequest,
            StopProjectRequest,
            StopProjectResponse,
            ResumeProjectResponse,
            OwnerRoutineItem,
            RoutineListResponse,
            CreateRoutineRequest,
            UpdateRoutineRequest,
            OwnerProductDetail,
            ProductListResponse,
            CreateProductRequest,
            UpdateProductRequest,
            UpdateProductPolicyRequest,
            OidcSettingsSummary,
            GuardrailDefaultsSummary,
            WritingPipelineStatusSummary,
            LinearStageMappingEntry,
            TeamLinearMappingsItem,
            OwnerSettingsResponse,
            UpdateLinearMappingsRequest,
            RuntimeProviderStatus,
            RuntimeProviderCapabilities,
            ProviderAuthSessionState,
            ProviderAuthSessionSnapshot,
            RuntimeProviderItem,
            RuntimeProvidersListResponse,
            UpdateRuntimeProviderRequest,
            SubmitProviderAuthCodeRequest,
            ProviderAuthStatusResponse,
            AiChatRole,
            WorkspaceAiHistoryTurn,
            WorkspaceAiContextHint,
            WorkspaceAiChatRequest,
            WorkspaceAiChatStatus,
            WorkspaceAiChatResponse,
            AgentChatSessionSummary,
            AgentChatMessageItem,
            ChatContextUsage,
            ChatSubAgentStatus,
            ChatSubAgentItem,
            ChatSlashCommandSummary,
            ChatSkillSource,
            ChatSkillSummary,
            ChatSkillsCatalogResponse,
            CompactChatSessionResponse,
            ChatSessionListResponse,
            CreateChatSessionRequest,
            AgentChatSessionDetailResponse,
            UpdateChatSessionRequest,
            PostChatMessageRequest,
            PostChatMessageResponse,
            ChatProvidersResponse,
            AgentChatTurnItem,
            ChatTurnListResponse,
            CreateChatTurnRequest,
            CreateChatTurnResponse,
            InterruptChatTurnRequest,
            InterruptChatTurnResponse,
            SteerChatTurnRequest,
            SteerChatTurnResponse,
            ResolveChatApprovalRequest,
            ResolveChatApprovalResponse,
            AgentChatEventItem,
            ChatEventsListResponse,
            MarkChatSessionReadRequest,
            MarkChatSessionReadResponse,
            ChatTurnDiffResponse,
            RollbackChatCheckpointResponse,
            OrgChatStreamEvent,
            WorkerMeResponse,
            WorkerProjectStatus,
            WorkerPendingQuestionStatus,
            WorkerStopDirective,
            WorkerDirectives,
            WorkerTicketSummary,
            WorkerProjectSummary,
            WorkerPendingQuestionSummary,
            WorkerTaskContextResponse,
            WorkerProgressRequest,
            WorkerProgressResponse,
            WorkerAskQuestionRequest,
            WorkerAskQuestionResponse,
            WorkerConsultAgentRequest,
            WorkerConsultAgentResponse,
            WorkerCreateChildTicketRequest,
            WorkerCreateChildTicketResponse,
            WorkerArtifactCategory,
            WorkerArtifactEncoding,
            WorkerArtifactRetentionClass,
            WorkerUploadArtifactRequest,
            WorkerUploadArtifactResponse,
            WorkerReportPullRequestRequest,
            WorkerReportPullRequestResponse,
            WorkerReviewGateStatus,
            HostKind,
            HostConnectionStatus,
            InstalledRuntimesSummary,
            HostItem,
            HostsListResponse,
            CreateHostPairingTokenRequest,
            CreateHostPairingTokenResponse,
            LinkHostRequest,
            LinkHostResponse,
            UpdateHostRequest,
            UnlinkHostResponse,
            AgentHarnessAuthStatus,
            AgentHarnessAuthItem,
            UpdateAgentHarnessAuthRequest,
            AgentAuthStatusResponse,
            AgentModelOptionChoice,
            AgentModelCapabilityOption,
            AgentModelOption,
            AgentModelsStatus,
            AgentModelsResponse,
            OrgRuntimeModelPolicyItem,
            ModelPolicyResponse,
            UpdateModelPolicyRequest,
            UpdateTeamRequest,
            CommsParticipantSummary,
            CommsParticipantItem,
            CommsRoomSummary,
            CommsRoomListResponse,
            CommsMessageItem,
            CommsTurnItem,
            CommsEventItem,
            CommsRoomDetailResponse,
            CreateCommsRoomRequest,
            PostCommsMessageRequest,
            PostCommsMessageResponse,
            PauseCommsRoomRequest,
            InviteCommsParticipantRequest,
            ResolveCommsApprovalRequest,
            ResolveCommsApprovalResponse,
            CommsRoomActionResponse,
            CommsStreamEvent,
            WorkerReachableAgentItem,
            WorkerReachableAgentsResponse,
            WorkerOpenCommsRoomRequest,
            WorkerOpenCommsRoomResponse,
            WorkerEscalateCommsRoomRequest,
            WorkerEscalateCommsRoomResponse,
            WorkerCloseCommsRoomRequest,
            AgentQuestionOption,
            AgentQuestionPrompt,
            AgentQuestionAnswer,
            AgentQuestionStatus,
            AgentQuestionSourceKind,
            AgentQuestionItem,
            WorkerAgentQuestionOptionInput,
            WorkerAgentQuestionPromptInput,
            WorkerCreateAgentQuestionRequest,
            WorkerCreateAgentQuestionResponse,
            AnswerAgentQuestionRequest
        )
    ),
    modifiers(&SecurityAddon),
    tags(
        (name = "system", description = "Service health and public capability metadata"),
        (name = "auth", description = "Owner OIDC + PKCE sessions, CSRF protection, and worker token administration"),
        (name = "owner", description = "Authenticated owner workspace dashboard, Kanban board, search, and saved views"),
        (name = "hosts", description = "Linked remote hosts, authenticated host tunnels, and per-agent single-harness authentication"),
        (name = "worker", description = "Agent worker bearer-token endpoints")
    )
)]
pub struct ApiDoc;

struct SecurityAddon;

impl Modify for SecurityAddon {
    fn modify(&self, openapi: &mut utoipa::openapi::OpenApi) {
        let components = openapi.components.get_or_insert_with(Default::default);
        components.add_security_scheme(
            "owner_cookie",
            SecurityScheme::ApiKey(ApiKey::Cookie(ApiKeyValue::with_description(
                SESSION_COOKIE_NAME,
                "HttpOnly owner session cookie issued after Web OIDC + PKCE login.",
            ))),
        );
        components.add_security_scheme(
            "csrf_token",
            SecurityScheme::ApiKey(ApiKey::Header(ApiKeyValue::with_description(
                CSRF_HEADER_NAME,
                "Session-bound CSRF header required on state-changing requests authenticated via the owner session cookie.",
            ))),
        );
        components.add_security_scheme(
            "owner_bearer",
            SecurityScheme::Http(
                HttpBuilder::new()
                    .scheme(HttpAuthScheme::Bearer)
                    .bearer_format("opaque")
                    .description(Some(
                        "Revocable native desktop/mobile owner bearer token issued via desktop PKCE exchange.",
                    ))
                    .build(),
            ),
        );
        components.add_security_scheme(
            "worker_bearer",
            SecurityScheme::Http(
                HttpBuilder::new()
                    .scheme(HttpAuthScheme::Bearer)
                    .bearer_format("opaque")
                    .description(Some(
                        "Revocable agent worker bearer token bound to an organization and agent identity.",
                    ))
                    .build(),
            ),
        );
        components.add_security_scheme(
            "host_bearer",
            SecurityScheme::Http(
                HttpBuilder::new()
                    .scheme(HttpAuthScheme::Bearer)
                    .bearer_format("opaque")
                    .description(Some(
                        "Revocable linked remote host bearer token used to authenticate outbound WebSocket tunnels.",
                    ))
                    .build(),
            ),
        );
    }
}

/// Builds the typed [`utoipa::openapi::OpenApi`] document for Dispatch.
pub fn build_openapi() -> utoipa::openapi::OpenApi {
    ApiDoc::openapi()
}

/// Renders the OpenAPI v3.1 document as pretty-printed, canonically key-sorted JSON
/// ending with a trailing newline.
pub fn render_openapi_json() -> Result<String, serde_json::Error> {
    let value = serde_json::to_value(build_openapi())?;
    let canonical = canonicalize_json(value);
    let mut rendered = serde_json::to_string_pretty(&canonical)?;
    rendered.push('\n');
    Ok(rendered)
}

fn canonicalize_json(value: Value) -> Value {
    match value {
        Value::Object(map) => {
            let sorted: BTreeMap<String, Value> = map
                .into_iter()
                .map(|(key, val)| (key, canonicalize_json(val)))
                .collect();
            let mut out = Map::with_capacity(sorted.len());
            for (key, val) in sorted {
                out.insert(key, val);
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.into_iter().map(canonicalize_json).collect()),
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::fmt;

    use serde::de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor};
    use serde_json::Value;

    use super::*;
    use crate::REGISTERED_API_OPERATIONS;

    /// Deserializer visitor that verifies every JSON object in the raw serialized stream
    /// emits keys in strictly ascending lexicographic order (independent of `serde_json`'s
    /// `Map` backing implementation).
    struct SortedKeysVerifier;

    impl<'de> DeserializeSeed<'de> for SortedKeysVerifier {
        type Value = ();

        fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
        where
            D: serde::Deserializer<'de>,
        {
            deserializer.deserialize_any(self)
        }
    }

    impl<'de> Visitor<'de> for SortedKeysVerifier {
        type Value = ();

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("any JSON value with canonically sorted object keys")
        }

        fn visit_bool<E>(self, _v: bool) -> Result<(), E> {
            Ok(())
        }
        fn visit_i64<E>(self, _v: i64) -> Result<(), E> {
            Ok(())
        }
        fn visit_u64<E>(self, _v: u64) -> Result<(), E> {
            Ok(())
        }
        fn visit_f64<E>(self, _v: f64) -> Result<(), E> {
            Ok(())
        }
        fn visit_str<E>(self, _v: &str) -> Result<(), E> {
            Ok(())
        }
        fn visit_unit<E>(self) -> Result<(), E> {
            Ok(())
        }

        fn visit_seq<A>(self, mut seq: A) -> Result<(), A::Error>
        where
            A: SeqAccess<'de>,
        {
            while seq.next_element_seed(SortedKeysVerifier)?.is_some() {}
            Ok(())
        }

        fn visit_map<A>(self, mut map: A) -> Result<(), A::Error>
        where
            A: MapAccess<'de>,
        {
            let mut prev_key: Option<String> = None;
            while let Some(key) = map.next_key::<String>()? {
                if let Some(prev) = &prev_key
                    && key.as_str() <= prev.as_str()
                {
                    return Err(de::Error::custom(format!(
                        "JSON object key `{key}` is out of canonical order after `{prev}`"
                    )));
                }
                prev_key = Some(key);
                map.next_value_seed(SortedKeysVerifier)?;
            }
            Ok(())
        }
    }

    fn assert_raw_json_keys_sorted(raw_json: &str) -> Result<(), serde_json::Error> {
        let mut deserializer = serde_json::Deserializer::from_str(raw_json);
        SortedKeysVerifier.deserialize(&mut deserializer)?;
        deserializer.end()
    }

    #[test]
    fn raw_json_key_order_verifier_rejects_unsorted_objects() {
        assert!(assert_raw_json_keys_sorted(r#"{"a":1,"b":{"c":2,"d":3}}"#).is_ok());
        assert!(assert_raw_json_keys_sorted(r#"{"b":1,"a":2}"#).is_err());
        assert!(assert_raw_json_keys_sorted(r#"{"a":{"z":1,"m":2}}"#).is_err());
    }

    #[test]
    fn openapi_spec_covers_all_routes_schemas_security_schemes_and_is_secret_free() {
        let first = render_openapi_json().expect("render openapi json");
        let second = render_openapi_json().expect("render openapi json deterministically");
        assert_eq!(first, second, "OpenAPI export must be deterministic");
        assert!(
            first.ends_with('\n'),
            "OpenAPI JSON must end with a trailing newline"
        );
        assert_raw_json_keys_sorted(&first)
            .expect("raw rendered OpenAPI JSON must have canonically sorted keys");

        let doc: Value = serde_json::from_str(&first).expect("valid json");
        assert_eq!(doc["openapi"], "3.1.0");
        assert_eq!(doc["info"]["title"], "Dispatch API");

        let paths = doc["paths"].as_object().expect("paths object");
        let expected_operations: BTreeSet<(&str, &str)> =
            REGISTERED_API_OPERATIONS.iter().copied().collect();
        assert_eq!(
            expected_operations.len(),
            REGISTERED_API_OPERATIONS.len(),
            "REGISTERED_API_OPERATIONS must not contain duplicate (path, method) entries"
        );

        let mut actual_operations = BTreeSet::new();
        for (path, item) in paths {
            let item_obj = item.as_object().expect("path item object");
            for method in ["get", "post", "put", "patch", "delete", "head", "options"] {
                if item_obj.contains_key(method) {
                    actual_operations.insert((path.as_str(), method));
                }
            }
        }
        assert_eq!(actual_operations, expected_operations);

        let schemas = doc["components"]["schemas"]
            .as_object()
            .expect("components.schemas object");
        for expected_schema in [
            "HealthResponse",
            "MetaResponse",
            "TicketStage",
            "RuntimeKind",
            "ObjectStoreBackend",
            "ExecutionGuardrails",
            "ProjectGuardrails",
            "OrgId",
            "AgentId",
            "CredentialId",
            "ErrorResponse",
            "SessionKind",
            "OwnerMeResponse",
            "CsrfTokenResponse",
            "LogoutResponse",
            "DesktopStartResponse",
            "DesktopExchangeRequest",
            "DesktopOwnerSummary",
            "DesktopExchangeResponse",
            "IssueWorkerTokenRequest",
            "IssueWorkerTokenResponse",
            "RevokeWorkerTokenResponse",
            "DashboardResponse",
            "LiveActivityKind",
            "LiveActivitySummary",
            "TicketListResponse",
            "CreateTicketRequest",
            "OwnerTicketSummary",
            "OwnerTicketDetailResponse",
            "UpdateTicketRequest",
            "TransitionTicketStageRequest",
            "StopTicketRequest",
            "StopTicketResponse",
            "ResumeTicketResponse",
            "WorkspaceSearchResponse",
            "SavedViewListResponse",
            "CreateSavedViewRequest",
            "SavedViewItem",
            "DeleteSavedViewResponse",
            "InboxListResponse",
            "InboxCardItem",
            "ResolveInboxCardRequest",
            "ResolveInboxCardResponse",
            "AgentsTeamsResponse",
            "OwnerAgentDetail",
            "UpdateAgentConfigRequest",
            "RotateAgentTokenRequest",
            "RotateAgentTokenResponse",
            "CreateRosterRequest",
            "CreateRosterRequestResponse",
            "ProjectListResponse",
            "OwnerProjectDetail",
            "CreateProjectRequest",
            "StopProjectRequest",
            "StopProjectResponse",
            "ResumeProjectResponse",
            "RoutineListResponse",
            "OwnerRoutineItem",
            "CreateRoutineRequest",
            "UpdateRoutineRequest",
            "ProductStatus",
            "ProductListResponse",
            "OwnerProductDetail",
            "CreateProductRequest",
            "UpdateProductRequest",
            "UpdateProductPolicyRequest",
            "OwnerSettingsResponse",
            "UpdateLinearMappingsRequest",
            "RuntimeProviderStatus",
            "RuntimeProviderCapabilities",
            "ProviderAuthSessionState",
            "ProviderAuthSessionSnapshot",
            "RuntimeProviderItem",
            "RuntimeProvidersListResponse",
            "UpdateRuntimeProviderRequest",
            "SubmitProviderAuthCodeRequest",
            "ProviderAuthStatusResponse",
            "WorkspaceAiChatRequest",
            "WorkspaceAiChatResponse",
            "ChatSessionId",
            "ChatMessageId",
            "ChatScopeKind",
            "ChatSessionStatus",
            "ChatMessageRole",
            "ChatMessageStatus",
            "AgentChatSessionSummary",
            "AgentChatMessageItem",
            "ChatSessionListResponse",
            "CreateChatSessionRequest",
            "AgentChatSessionDetailResponse",
            "UpdateChatSessionRequest",
            "PostChatMessageRequest",
            "PostChatMessageResponse",
            "ChatTurnId",
            "ChatAutonomyMode",
            "EffectiveChatAutonomy",
            "ChatTurnMode",
            "ChatTurnStatus",
            "ChatTurnEventKind",
            "HarnessCapabilities",
            "HarnessProviderDescriptor",
            "CreateAgentRequest",
            "ChatProvidersResponse",
            "AgentChatTurnItem",
            "ChatTurnListResponse",
            "CreateChatTurnRequest",
            "CreateChatTurnResponse",
            "InterruptChatTurnRequest",
            "InterruptChatTurnResponse",
            "SteerChatTurnRequest",
            "SteerChatTurnResponse",
            "AgentChatEventItem",
            "ChatEventsListResponse",
            "MarkChatSessionReadRequest",
            "MarkChatSessionReadResponse",
            "ChatTurnDiffResponse",
            "RollbackChatCheckpointResponse",
            "OrgChatStreamEvent",
            "WorkerMeResponse",
            "WorkerTaskContextResponse",
            "WorkerProgressRequest",
            "WorkerProgressResponse",
            "WorkerAskQuestionRequest",
            "WorkerAskQuestionResponse",
            "WorkerConsultAgentRequest",
            "WorkerConsultAgentResponse",
            "WorkerCreateChildTicketRequest",
            "WorkerCreateChildTicketResponse",
            "WorkerUploadArtifactRequest",
            "WorkerUploadArtifactResponse",
            "WorkerReportPullRequestRequest",
            "WorkerReportPullRequestResponse",
            "HostKind",
            "HostConnectionStatus",
            "InstalledRuntimesSummary",
            "HostItem",
            "HostsListResponse",
            "CreateHostPairingTokenRequest",
            "CreateHostPairingTokenResponse",
            "LinkHostRequest",
            "LinkHostResponse",
            "UpdateHostRequest",
            "UnlinkHostResponse",
            "AgentHarnessAuthStatus",
            "AgentHarnessAuthItem",
            "UpdateAgentHarnessAuthRequest",
            "AgentAuthStatusResponse",
            "AgentModelOptionChoice",
            "AgentModelCapabilityOption",
            "AgentModelOption",
            "AgentModelsStatus",
            "AgentModelsResponse",
        ] {
            assert!(
                schemas.contains_key(expected_schema),
                "missing expected component schema {expected_schema}"
            );
        }

        let security_schemes = doc["components"]["securitySchemes"]
            .as_object()
            .expect("components.securitySchemes object");
        assert_eq!(
            security_schemes["owner_cookie"]["in"], "cookie",
            "owner_cookie must be a cookie apiKey scheme"
        );
        assert_eq!(
            security_schemes["owner_cookie"]["name"],
            SESSION_COOKIE_NAME
        );
        assert_eq!(
            security_schemes["csrf_token"]["in"], "header",
            "csrf_token must be a header apiKey scheme"
        );
        assert_eq!(security_schemes["csrf_token"]["name"], CSRF_HEADER_NAME);
        assert_eq!(security_schemes["owner_bearer"]["scheme"], "bearer");
        assert_eq!(security_schemes["worker_bearer"]["scheme"], "bearer");
        assert_eq!(security_schemes["host_bearer"]["scheme"], "bearer");

        let lowered = first.to_ascii_lowercase();
        for forbidden in [
            "secret_access_key",
            "database_url",
            "dsp_sess_",
            "dsp_own_",
            "dsp_wrk_",
            "dsp_tx_",
            "dsp_flow_",
            "dpair_",
            "dhost_",
            "private_key",
            "password",
        ] {
            assert!(
                !lowered.contains(forbidden),
                "OpenAPI spec must not contain sensitive marker `{forbidden}`"
            );
        }
    }
}
