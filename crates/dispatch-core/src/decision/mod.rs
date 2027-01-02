//! Decision Inbox cards, actor identities, kind-safe resolutions, and exact-plan verification.

mod actor;
mod card;
mod error;
mod kind;
mod resolution;
mod transitions;
mod verification;

pub use self::actor::{DecisionActor, OperatorId};
pub use self::card::DecisionCard;
pub use self::error::DecisionError;
pub use self::kind::DecisionCardKind;
pub use self::resolution::{DecisionResolution, DecisionResolutionRecord};

#[cfg(test)]
mod tests;
