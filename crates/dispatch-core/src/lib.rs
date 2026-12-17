//! Core domain types, roster & policy boundaries, execution ownership state machines,
//! workflow transitions, guardrails, Decision Inbox cards, SHA-bound review gates,
//! and configuration shared across Dispatch services and tooling.

pub mod config;
pub mod decision;
pub mod domain;
pub mod execution;
pub mod guardrails;
pub mod ids;
pub mod org;
pub mod policy;
pub mod review;
pub mod workflow;

#[cfg(kani)]
mod kani_proofs;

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
    AgentId, CredentialId, DecisionCardId, DigestError, ExecutionId, GitCommitSha, HostId, IdError,
    OrgId, ProductId, ProjectId, ReviewId, Sha256Digest, TeamId, TicketId,
};
pub use org::{Agent, AgentStatus, OrgRoster, Organization, RosterError, Team};
pub use policy::{
    EnvironmentTier, PolicyError, PolicyScope, ProductPolicy, ProjectScope, RepoIdentifier,
    ScopeCheck, SubtaskScope, TargetEnvironment,
};
pub use review::{
    PullRequestRef, RecordedReview, ReviewGate, ReviewGateBlockReason, ReviewGateDecision,
    ReviewGateError, ReviewPolicy, ReviewRecord,
};
pub use workflow::{BlockerState, TicketKind, TicketStage, TicketWorkflow, WorkflowError};
