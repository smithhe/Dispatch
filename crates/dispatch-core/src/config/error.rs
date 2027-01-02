//! Error types returned when loading or validating Dispatch configuration.

use thiserror::Error;

use crate::guardrails::GuardrailError;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ConfigError {
    #[error("invalid value for {key}: {value}")]
    InvalidValue { key: &'static str, value: String },
    #[error(transparent)]
    Guardrails(#[from] GuardrailError),
}
