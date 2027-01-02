//! Cursor Cloud `/conversation` watermark extraction and cancellable HTTP response helpers.

use std::time::Duration;

use dispatch_core::RuntimeKind;
use http::header::{AUTHORIZATION, HeaderValue};
use serde_json::Value;
use tokio::sync::watch;
use tokio::time::timeout;

use super::super::super::{build_session_url, read_bounded_http_body, read_redacted_error_snippet};
use super::super::normalization::{extract_acp_content_text, sanitize_provider_text};
use super::super::types::ChatProviderError;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct CursorConversationWatermark {
    pub(super) last_assistant_message_id: Option<String>,
    pub(super) assistant_message_count: usize,
    pub(super) message_count: usize,
    pub(super) latest_assistant_text: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct CursorBaselineWatermark {
    pub(super) last_assistant_message_id: Option<String>,
    pub(super) assistant_message_count: Option<usize>,
    pub(super) message_count: Option<usize>,
}

impl CursorBaselineWatermark {
    pub(super) fn from_handle(val: &Value) -> Self {
        Self {
            last_assistant_message_id: val
                .get("last_assistant_message_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string),
            assistant_message_count: val
                .get("assistant_message_count")
                .and_then(Value::as_u64)
                .map(|n| n as usize),
            message_count: val
                .get("message_count")
                .and_then(Value::as_u64)
                .map(|n| n as usize),
        }
    }

    pub(super) fn has_watermark(&self) -> bool {
        self.last_assistant_message_id.is_some()
            || self.assistant_message_count.is_some()
            || self.message_count.is_some()
    }

    pub(super) fn is_advanced_by(&self, current: &CursorConversationWatermark) -> bool {
        if current.latest_assistant_text.is_none() {
            return false;
        }
        if let (Some(prev_id), Some(cur_id)) = (
            self.last_assistant_message_id.as_deref(),
            current.last_assistant_message_id.as_deref(),
        ) && cur_id != prev_id
        {
            return true;
        }
        if let Some(prev_count) = self.assistant_message_count
            && current.assistant_message_count > prev_count
        {
            return true;
        }
        if self.last_assistant_message_id.is_none()
            && self.assistant_message_count.is_none()
            && let Some(prev_msgs) = self.message_count
        {
            return current.message_count > prev_msgs;
        }
        false
    }
}

fn is_cursor_user_message(msg: &Value) -> bool {
    msg.get("type").and_then(Value::as_str).is_some_and(|t| {
        let lower = t.trim().to_ascii_lowercase();
        lower == "user_message" || lower == "user"
    }) || msg
        .get("role")
        .and_then(Value::as_str)
        .is_some_and(|r| r.trim().eq_ignore_ascii_case("user"))
}

fn is_cursor_assistant_message(msg: &Value) -> bool {
    msg.get("type").and_then(Value::as_str).is_some_and(|t| {
        let lower = t.trim().to_ascii_lowercase();
        lower == "assistant_message" || lower == "assistant"
    }) || msg
        .get("role")
        .and_then(Value::as_str)
        .is_some_and(|r| r.trim().eq_ignore_ascii_case("assistant"))
}

/// Extracts message counts, last assistant message ID, and the latest non-empty assistant reply
/// from a Cursor Cloud `GET /v0/agents/{id}/conversation` payload.
///
/// The reverse scan breaks immediately upon encountering a user message before any assistant
/// message so a follow-up turn never replays a prior turn's assistant answer.
fn extract_cursor_conversation_watermark(val: &Value) -> Option<CursorConversationWatermark> {
    let messages = val
        .get("messages")
        .and_then(Value::as_array)
        .or_else(|| val.as_array())?;
    let mut assistant_message_count = 0usize;
    let mut last_assistant_message_id: Option<String> = None;
    for msg in messages {
        if is_cursor_assistant_message(msg) {
            assistant_message_count += 1;
            if let Some(id) = msg
                .get("id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                last_assistant_message_id = Some(id.to_string());
            }
        }
    }
    let mut latest_assistant_text = None;
    for msg in messages.iter().rev() {
        if is_cursor_user_message(msg) {
            break;
        }
        if !is_cursor_assistant_message(msg) {
            continue;
        }
        let text = msg
            .get("text")
            .and_then(Value::as_str)
            .map(str::to_string)
            .or_else(|| msg.get("content").and_then(extract_acp_content_text));
        if let Some(t) = text
            && !t.trim().is_empty()
        {
            latest_assistant_text = Some(t);
            break;
        }
    }
    Some(CursorConversationWatermark {
        last_assistant_message_id,
        assistant_message_count,
        message_count: messages.len(),
        latest_assistant_text,
    })
}

/// Extracts the latest non-empty assistant reply from a Cursor Cloud
/// `GET /v0/agents/{id}/conversation` payload, returning `None` if a user message appears after
/// the latest assistant message.
#[cfg(test)]
pub(in crate::runtime::chat_provider) fn extract_cursor_conversation_reply(
    val: &Value,
) -> Option<String> {
    extract_cursor_conversation_watermark(val).and_then(|w| w.latest_assistant_text)
}

pub(super) async fn read_bounded_cancellable_error_snippet(
    resp: &mut reqwest::Response,
    cancel_rx: &mut watch::Receiver<bool>,
    deadline: tokio::time::Instant,
    secrets: &[&str],
) -> Result<String, ChatProviderError> {
    let remaining = deadline
        .saturating_duration_since(tokio::time::Instant::now())
        .min(Duration::from_secs(5));
    if remaining.is_zero() {
        return Ok("error body read timed out".to_string());
    }
    tokio::select! {
        _ = cancel_rx.changed() => Err(ChatProviderError::Interrupted {
            partial_text: None,
            reason: "interrupted by owner".to_string(),
        }),
        res = timeout(remaining, read_redacted_error_snippet(resp, secrets)) => match res {
            Ok(snippet) => Ok(sanitize_provider_text(&snippet, secrets)),
            Err(_) => Ok("error body read timed out".to_string()),
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn fetch_cursor_conversation(
    client: &reqwest::Client,
    base_url: &url::Url,
    remote_id: &str,
    auth_val: &HeaderValue,
    max_response_bytes: usize,
    cancel_rx: &mut watch::Receiver<bool>,
    deadline: tokio::time::Instant,
    secrets: &[&str],
) -> Result<Option<CursorConversationWatermark>, ChatProviderError> {
    let conv_remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    if conv_remaining.is_zero() {
        return Ok(None);
    }
    let Ok(conv_url) = build_session_url(
        base_url,
        &["v0", "agents"],
        remote_id,
        &["conversation"],
        RuntimeKind::CursorCloud,
    ) else {
        return Ok(None);
    };
    let conv_fut = client
        .get(conv_url)
        .header(AUTHORIZATION, auth_val.clone())
        .send();
    let conv_resp = tokio::select! {
        _ = cancel_rx.changed() => {
            return Err(ChatProviderError::Interrupted {
                partial_text: None,
                reason: "interrupted by owner".to_string(),
            });
        }
        res = timeout(conv_remaining, conv_fut) => res.ok().and_then(Result::ok),
    };
    let Some(mut resp) = conv_resp else {
        return Ok(None);
    };
    if !resp.status().is_success() {
        return Ok(None);
    }
    let conv_body_rem = deadline.saturating_duration_since(tokio::time::Instant::now());
    if conv_body_rem.is_zero() {
        return Ok(None);
    }
    let conv_bytes = tokio::select! {
        _ = cancel_rx.changed() => {
            return Err(ChatProviderError::Interrupted {
                partial_text: None,
                reason: "interrupted by owner".to_string(),
            });
        }
        res = timeout(
            conv_body_rem,
            read_bounded_http_body(
                &mut resp,
                max_response_bytes,
                RuntimeKind::CursorCloud,
                secrets,
            ),
        ) => res.ok().and_then(Result::ok),
    };
    let Some(bytes) = conv_bytes else {
        return Ok(None);
    };
    let Ok(conv_val) = serde_json::from_slice::<Value>(&bytes) else {
        return Ok(None);
    };
    Ok(extract_cursor_conversation_watermark(&conv_val))
}
