//! Core domain types, workflow state machines, guardrails, and configuration
//! shared across Dispatch services and tooling.

pub mod config;
pub mod domain;
pub mod guardrails;
pub mod workflow;

pub use config::{ConfigError, ObjectStoreBackend, ObjectStoreConfig, OidcConfig, ServerConfig};
pub use domain::{ExecutionOutcome, ReviewVerdict, RuntimeKind, StopScope};
pub use guardrails::{ExecutionGuardrails, GoalGuardrails, GuardrailError};
pub use workflow::{BlockerState, TicketStage, TicketWorkflow, WorkflowError};
