//! Interactive agent chat domain enums, autonomy attenuation, parsing, and validations.

mod autonomy;
mod error;
mod message;
mod parsing;
mod session;
mod turn;
mod validation;

pub use self::autonomy::{
    ChatAutonomyMode, EffectiveChatAutonomy, clamp_autonomy_for_runtime,
    compute_effective_chat_autonomy,
};
pub use self::error::ChatError;
pub use self::message::{ChatMessageRole, ChatMessageStatus};
pub use self::session::{ChatScopeKind, ChatSessionStatus};
pub use self::turn::{ChatTurnEventKind, ChatTurnMode, ChatTurnStatus};
pub use self::validation::{
    MAX_CHAT_BASE_REF_LEN, MAX_CHAT_MESSAGE_CONTENT_LEN, MAX_CHAT_SESSION_TITLE_LEN,
    default_chat_session_title, validate_chat_base_ref, validate_chat_message_content,
    validate_chat_scope_binding, validate_chat_session_title, validate_session_autonomy_override,
};

#[cfg(test)]
mod tests;
