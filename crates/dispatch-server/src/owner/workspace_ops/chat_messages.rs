//! Legacy synchronous Agent Chat message posting and in-flight turn concurrency guard.

use std::collections::HashSet;
use std::sync::{Arc, Mutex as StdMutex};

use dispatch_core::{
    ChatMessageId, ChatMessageRole, ChatMessageStatus, ChatSessionId, OrgId,
    validate_chat_message_content,
};

use super::super::OwnerError;
use super::super::ai::{AgentChatPersona, WorkspaceAiHarnessError, WorkspaceAiService};
use super::super::backend::AppendChatMessageInput;
use super::super::service::{OwnerService, generate_random_hex_id};
use super::super::types::{PostChatMessageRequest, PostChatMessageResponse, WorkspaceAiChatStatus};
use super::chat_enrichment::format_chat_message;
use super::shared::{MAX_AI_HISTORY_TURN_LEN, truncate_utf8_bytes};

const MAX_AGENT_CHAT_HISTORY_TURNS: usize = 16;

impl OwnerService {
    /// `POST /api/v1/chat/sessions/{session_id}/messages`
    pub async fn post_chat_message(
        &self,
        ai_service: &WorkspaceAiService,
        chat_runtime: &super::super::chat_engine::ChatRuntimeEngine,
        requested_org_id: Option<&str>,
        session_id: &ChatSessionId,
        req: PostChatMessageRequest,
    ) -> Result<PostChatMessageResponse, OwnerError> {
        let content = validate_chat_message_content(&req.content).map_err(|err| match err {
            dispatch_core::ChatError::EmptyField { .. } => {
                OwnerError::BadRequest("message content must not be empty")
            }
            dispatch_core::ChatError::TooLong { .. } => {
                OwnerError::BadRequest("message content exceeds maximum length")
            }
            _ => OwnerError::BadRequest("invalid chat message content"),
        })?;

        let Some((org_id, org_name)) = self.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("chat session not found"));
        };

        // Serialize turns per `(org_id, session_id)` across BOTH legacy `POST /messages` and
        // `ChatRuntimeEngine` (`POST /turns`) so overlapping turns never interleave.
        let runtime_slot_guard = chat_runtime
            .try_acquire_legacy_session_slot(&org_id, session_id)
            .ok_or(OwnerError::Conflict(
                "a live chat turn is already in progress for this session",
            ))?;
        let turn_guard =
            ChatTurnGuard::try_acquire(&self.in_flight_chat_turns, &org_id, session_id).ok_or(
                OwnerError::Conflict("a chat turn is already in progress for this session"),
            )?;

        // Also reject if any durable `queued` or `running` turn exists on this session.
        if self
            .backend
            .list_chat_turns_for_session(&org_id, session_id)
            .await?
            .iter()
            .any(|t| t.status.is_active())
        {
            return Err(OwnerError::Conflict(
                "a durable chat turn is currently queued or running for this session",
            ));
        }

        // Redact secrets BEFORE durable persistence so raw credentials never enter
        // `agent_chat_messages.content`, `owner_message`, `GET` transcripts, or previews.
        let (redacted_owner_content, _) = ai_service.redact_text(&content);
        let safe_owner_content = truncate_utf8_bytes(
            redacted_owner_content.replace('\0', "").trim(),
            dispatch_core::MAX_CHAT_MESSAGE_CONTENT_LEN,
        );

        // 1-4. Execute owner persistence, bounded history/grounding assembly, sandboxed AI turn,
        // and paired agent reply persistence inside a single detached tokio task holding
        // `turn_guard`. Running `append_owner_chat_message` inside the spawned task eliminates
        // the cancellation window between committing the owner row and spawning the completion
        // task: validation/404/409 errors return immediately without persisting anything, while
        // any committed owner message always completes with a paired reply (or honest error turn)
        // before `turn_guard` is released.
        let owner_msg_id = ChatMessageId::new(generate_random_hex_id("cmsg_")?)
            .map_err(|_| OwnerError::Internal)?;
        let task_ai = ai_service.clone();
        let task_backend = Arc::clone(&self.backend);
        let task_org_id = org_id.clone();
        let task_org_name = org_name.clone();
        let task_session_id = session_id.clone();
        let task_runtime = chat_runtime.clone();
        let completion_handle = tokio::spawn(async move {
            let _runtime_slot_guard = runtime_slot_guard;
            let _turn_guard = turn_guard;

            let (session_after_owner, owner_msg_rec) = task_backend
                .append_owner_chat_message(&AppendChatMessageInput {
                    id: owner_msg_id,
                    org_id: task_org_id.clone(),
                    session_id: task_session_id.clone(),
                    role: ChatMessageRole::Owner,
                    content: safe_owner_content.clone(),
                    model: None,
                    status: ChatMessageStatus::Completed,
                })
                .await?;
            let owner_msg_seq = owner_msg_rec.seq;

            struct PreparedAgentChatTurn {
                history: Vec<(String, String)>,
                persona: AgentChatPersona,
                grounded_context: String,
            }

            let prep_result: Result<PreparedAgentChatTurn, OwnerError> = async {
                let all_messages = task_backend
                    .list_chat_messages_for_session(&task_org_id, &task_session_id)
                    .await?;
                let history: Vec<(String, String)> = all_messages
                    .iter()
                    .filter(|m| {
                        m.seq < owner_msg_seq
                            && !(m.role == ChatMessageRole::Agent
                                && m.status != ChatMessageStatus::Completed)
                    })
                    .rev()
                    .take(MAX_AGENT_CHAT_HISTORY_TURNS)
                    .collect::<Vec<_>>()
                    .into_iter()
                    .rev()
                    .map(|m| {
                        let role_label = match m.role {
                            ChatMessageRole::Owner => "owner",
                            ChatMessageRole::Agent => "agent",
                            ChatMessageRole::System => "system",
                        };
                        let (safe_hist_content, _) = task_ai.redact_text(&m.content);
                        (
                            role_label.to_string(),
                            truncate_utf8_bytes(&safe_hist_content, MAX_AI_HISTORY_TURN_LEN),
                        )
                    })
                    .collect();

                let (persona, grounded_context) = Self::build_agent_chat_grounding(
                    task_backend.as_ref(),
                    &task_ai,
                    &task_org_id,
                    &task_org_name,
                    &session_after_owner,
                )
                .await?;
                Ok(PreparedAgentChatTurn {
                    history,
                    persona,
                    grounded_context,
                })
            }
            .await;

            let (assistant_status, reply_status, reply_text, reply_model) = match prep_result {
                Ok(PreparedAgentChatTurn {
                    history,
                    persona,
                    grounded_context,
                }) => {
                    let (ai_result, _redacted) = task_ai
                        .ask_agent(
                            task_org_id.as_str().to_string(),
                            persona,
                            grounded_context,
                            history,
                            safe_owner_content,
                        )
                        .await;

                    match ai_result {
                        Ok(resp) => (
                            WorkspaceAiChatStatus::Answered,
                            ChatMessageStatus::Completed,
                            resp.reply,
                            resp.model,
                        ),
                        Err(WorkspaceAiHarnessError::Unconfigured) => (
                            WorkspaceAiChatStatus::Unconfigured,
                            ChatMessageStatus::Unavailable,
                            "Interactive agent chat is not configured on this server. Set DISPATCH_AI_CHAT_ENABLED=true with a local ACP binary to enable live agent replies.".to_string(),
                            None,
                        ),
                        Err(WorkspaceAiHarnessError::Saturated) => (
                            WorkspaceAiChatStatus::Unavailable,
                            ChatMessageStatus::Unavailable,
                            "The agent chat runtime is currently busy handling other requests. Your message was saved; please retry shortly.".to_string(),
                            None,
                        ),
                        Err(WorkspaceAiHarnessError::Timeout) => (
                            WorkspaceAiChatStatus::Unavailable,
                            ChatMessageStatus::Error,
                            "The agent timed out before completing a reply. Your message was saved; please try again with a shorter prompt.".to_string(),
                            None,
                        ),
                        Err(WorkspaceAiHarnessError::Unavailable { reason }) => {
                            tracing::warn!(
                                org_id = %task_org_id,
                                session_id = %task_session_id,
                                reason = %reason,
                                "interactive agent chat harness unavailable"
                            );
                            (
                                WorkspaceAiChatStatus::Unavailable,
                                ChatMessageStatus::Unavailable,
                                "The agent chat runtime is temporarily unavailable. Your message was saved; check server ACP harness configuration and logs.".to_string(),
                                None,
                            )
                        }
                    }
                }
                Err(prep_err) => {
                    tracing::error!(
                        org_id = %task_org_id,
                        session_id = %task_session_id,
                        error = ?prep_err,
                        "failed to load chat history or grounding after persisting owner message"
                    );
                    (
                        WorkspaceAiChatStatus::Unavailable,
                        ChatMessageStatus::Error,
                        "The server could not assemble conversation context for this turn. Your message was saved; please retry shortly.".to_string(),
                        None,
                    )
                }
            };

            let agent_msg_id = match generate_random_hex_id("cmsg_")
                .and_then(|raw| ChatMessageId::new(raw).map_err(|_| OwnerError::Internal))
            {
                Ok(id) => id,
                Err(err) => {
                    tracing::error!(
                        org_id = %task_org_id,
                        session_id = %task_session_id,
                        error = ?err,
                        "failed to allocate agent chat reply message id before releasing turn guard"
                    );
                    return Err(err);
                }
            };
            let (final_session, agent_msg_rec) = match task_backend
                .append_agent_chat_reply(&AppendChatMessageInput {
                    id: agent_msg_id,
                    org_id: task_org_id.clone(),
                    session_id: task_session_id.clone(),
                    role: ChatMessageRole::Agent,
                    content: reply_text,
                    model: reply_model,
                    status: reply_status,
                })
                .await
            {
                Ok(persisted) => persisted,
                Err(err) => {
                    tracing::error!(
                        org_id = %task_org_id,
                        session_id = %task_session_id,
                        error = ?err,
                        "failed to persist paired agent chat reply before releasing turn guard"
                    );
                    return Err(err);
                }
            };
            task_runtime.publish_session_lifecycle_event(&final_session, "message_completed");
            Ok::<_, OwnerError>((
                owner_msg_rec,
                final_session,
                agent_msg_rec,
                assistant_status,
            ))
        });

        let (owner_msg_rec, final_session, agent_msg_rec, assistant_status) = completion_handle
            .await
            .map_err(|_| OwnerError::Internal)??;

        let enrichment = self.load_chat_enrichment(&org_id).await?;
        Ok(PostChatMessageResponse {
            session: enrichment.format_session(&final_session),
            owner_message: format_chat_message(owner_msg_rec),
            agent_message: format_chat_message(agent_msg_rec),
            assistant_status,
        })
    }
}

struct ChatTurnGuard {
    in_flight: Arc<StdMutex<HashSet<(OrgId, ChatSessionId)>>>,
    key: (OrgId, ChatSessionId),
}

impl ChatTurnGuard {
    fn try_acquire(
        in_flight: &Arc<StdMutex<HashSet<(OrgId, ChatSessionId)>>>,
        org_id: &OrgId,
        session_id: &ChatSessionId,
    ) -> Option<Self> {
        let key = (org_id.clone(), session_id.clone());
        let mut guard = in_flight.lock().unwrap_or_else(|e| e.into_inner());
        if !guard.insert(key.clone()) {
            return None;
        }
        Some(Self {
            in_flight: Arc::clone(in_flight),
            key,
        })
    }
}

impl Drop for ChatTurnGuard {
    fn drop(&mut self) {
        let mut guard = self.in_flight.lock().unwrap_or_else(|e| e.into_inner());
        guard.remove(&self.key);
    }
}
