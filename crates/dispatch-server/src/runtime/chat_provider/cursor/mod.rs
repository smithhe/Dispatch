//! Cursor Cloud outbound HTTPS chat provider and conversation watermark helpers.

mod conversation;
mod provider;

pub use provider::CursorCloudChatProvider;

#[cfg(test)]
pub(super) use conversation::extract_cursor_conversation_reply;
