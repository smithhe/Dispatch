//! Core domain types, roster & policy boundaries, execution ownership state machines,
//! workflow transitions, guardrails, Decision Inbox cards, SHA-bound review gates,
//! and configuration shared across Dispatch services and tooling.

pub mod chat;
pub mod comms;
pub mod config;
pub mod decision;
pub mod domain;
pub mod execution;
pub mod guardrails;
pub mod ids;
pub mod org;
pub mod policy;
pub mod product;
pub mod review;
pub mod workflow;

#[cfg(kani)]
mod kani_proofs;

pub use chat::{
    ChatAutonomyMode, ChatError, ChatMessageRole, ChatMessageStatus, ChatScopeKind,
    ChatSessionStatus, ChatTurnEventKind, ChatTurnMode, ChatTurnStatus, EffectiveChatAutonomy,
    MAX_CHAT_BASE_REF_LEN, MAX_CHAT_MESSAGE_CONTENT_LEN, MAX_CHAT_SESSION_TITLE_LEN,
    clamp_autonomy_for_runtime, compute_effective_chat_autonomy, default_chat_session_title,
    validate_chat_base_ref, validate_chat_message_content, validate_chat_scope_binding,
    validate_chat_session_title, validate_session_autonomy_override,
};
pub use comms::{
    COMMS_ROOM_CONTINUE_TURN_INCREMENT, CommsError, CommsMessageSenderKind, CommsRoomKind,
    CommsRoomStatus, CommsTurnStatus, DEFAULT_COMMS_ROOM_TURN_LIMIT,
    MAX_ACTIVE_COMMS_ROOMS_PER_AGENT, MAX_COMMS_MENTIONS_PER_MESSAGE,
    MAX_COMMS_MESSAGE_CONTENT_LEN, MAX_COMMS_ROOM_TITLE_LEN, MAX_COMMS_ROOM_TOPIC_LEN,
    MAX_COMMS_ROOM_TURN_LIMIT, validate_comms_mentions, validate_comms_message_content,
    validate_comms_room_title, validate_comms_room_topic, validate_comms_turn_limit,
};
pub use config::{ConfigError, ObjectStoreBackend, ObjectStoreConfig, OidcConfig, ServerConfig};
pub use decision::{
    DecisionActor, DecisionCard, DecisionCardKind, DecisionError, DecisionResolution,
    DecisionResolutionRecord, OperatorId,
};
pub use domain::{
    ActionType, ExecutionOutcome, ReviewVerdict, RuntimeKind, StopScope, TerminalOutcome,
};
pub use execution::{
    ExecutionError, ExecutionLocks, ExecutionRecord, ExecutionRequest, StopControl, StopReport,
};
pub use guardrails::{
    ExecutionGuardrailStatus, ExecutionGuardrails, GuardrailError, ProjectGuardrailStatus,
    ProjectGuardrails, ProjectLimitExceeded, ProjectUsage,
};
pub use ids::{
    AgentId, ChatMessageId, ChatSessionId, ChatTurnId, CredentialId, DecisionCardId, DigestError,
    ExecutionId, GitCommitSha, HostId, IdError, LOCAL_HOST_ID, OrgId, ProductId, ProjectId,
    ReviewId, RoomId, RoomMessageId, RoomTurnId, Sha256Digest, TeamId, TicketId,
};
pub use org::{Agent, AgentStatus, OrgRoster, Organization, RosterError, Team};
pub use policy::{
    EnvironmentTier, PolicyError, PolicyScope, ProductPolicy, ProjectScope, RepoIdentifier,
    ScopeCheck, SubtaskScope, TargetEnvironment,
};
pub use product::{
    MAX_PRODUCT_DESCRIPTION_LEN, MAX_PRODUCT_NAME_LEN, MAX_PRODUCT_SLUG_LEN, Product, ProductError,
    ProductStatus, default_product_name_from_id, slugify_product_name, validate_product_slug,
};
pub use review::{
    PullRequestRef, RecordedReview, ReviewGate, ReviewGateBlockReason, ReviewGateDecision,
    ReviewGateError, ReviewPolicy, ReviewRecord,
};
pub use workflow::{BlockerState, TicketKind, TicketStage, TicketWorkflow, WorkflowError};
