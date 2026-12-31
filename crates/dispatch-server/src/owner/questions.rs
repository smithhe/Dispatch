//! Inline structured agent questions (`ask_question`), owner answer/dismiss endpoints,
//! and originating `/chat` <-> `/comms` question bridge helpers.

use std::collections::{HashMap, HashSet};

use axum::Json;
use axum::extract::rejection::{JsonRejection, PathRejection, QueryRejection};
use axum::extract::{Path, Query, State};
use axum::http::header::{CACHE_CONTROL, PRAGMA};
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use dispatch_core::{
    AgentStatus, ChatSessionId, ChatSessionStatus, CommsMessageSenderKind, CommsRoomStatus,
    MAX_CHAT_MESSAGE_CONTENT_LEN, MAX_COMMS_MESSAGE_CONTENT_LEN, OrgId, RoomId,
};
use rand::TryRngCore as _;
use rand::rngs::OsRng;
use serde::Serialize;
use serde_json::json;

use crate::AppState;
use crate::auth::{ErrorResponse, OwnerPrincipal, WorkerPrincipal};
use crate::runtime::ChatTurnEvent;

use super::OwnerError;
use super::ai::WorkspaceAiService;
use super::backend::{
    AppendChatEventInput, COMMS_ERR_ESCALATION_CARD_MISMATCH, COMMS_ERR_ROOM_CLOSED,
    CreateAgentQuestionRecord, DecisionCardRecord, EscalateCommsRoomInput,
    LinkedEscalationCardResolution, ResolveDecisionCardInput,
};
use super::chat_engine::{ChatRuntimeEngine, format_chat_event};
use super::comms_engine::CommsRuntimeEngine;
use super::comms_handlers::CommsOrgQuery;
use super::service::OwnerService;
use super::types::{
    AgentQuestionAnswer, AgentQuestionItem, AgentQuestionOption, AgentQuestionPrompt,
    AgentQuestionSourceKind, AgentQuestionStatus, AnswerAgentQuestionRequest,
    InboxResolutionAction, WorkerAgentQuestionPromptInput, WorkerCreateAgentQuestionRequest,
    WorkerCreateAgentQuestionResponse,
};

const MAX_QUESTIONS_PER_REQUEST: usize = 6;
const MAX_OPTIONS_PER_QUESTION: usize = 8;
const MAX_QUESTION_TITLE_CHARS: usize = 160;
const MAX_QUESTION_CONTEXT_CHARS: usize = 4000;
const MAX_QUESTION_HEADER_CHARS: usize = 64;
const MAX_QUESTION_PROMPT_CHARS: usize = 2000;
const MAX_OPTION_LABEL_CHARS: usize = 160;
const MAX_OPTION_DESCRIPTION_CHARS: usize = 512;
const MAX_ANSWER_TEXT_CHARS: usize = 4000;
const MAX_FORMATTED_ANSWER_BYTES: usize =
    if MAX_COMMS_MESSAGE_CONTENT_LEN < MAX_CHAT_MESSAGE_CONTENT_LEN {
        MAX_COMMS_MESSAGE_CONTENT_LEN
    } else {
        MAX_CHAT_MESSAGE_CONTENT_LEN
    };
const MAX_QUESTION_ID_LEN: usize = 64;
const AWAITING_OWNER_ANSWER_INSTRUCTION: &str = "Your question has been delivered to the owner. Stop this turn now and wait for the owner's response.";

fn no_store_json<T: Serialize>(status: StatusCode, body: T) -> Response {
    let mut response = (status, Json(body)).into_response();
    let headers = response.headers_mut();
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(PRAGMA, HeaderValue::from_static("no-cache"));
    response
}

fn parse_query<T>(query: Result<Query<T>, QueryRejection>) -> Result<T, OwnerError> {
    query
        .map(|Query(inner)| inner)
        .map_err(|_| OwnerError::BadRequest("invalid query parameters"))
}

fn parse_json<T>(payload: Result<Json<T>, JsonRejection>) -> Result<T, OwnerError> {
    payload
        .map(|Json(inner)| inner)
        .map_err(|_| OwnerError::BadRequest("invalid JSON request body"))
}

fn parse_question_id(path: Result<Path<String>, PathRejection>) -> Result<String, OwnerError> {
    let Path(raw) =
        path.map_err(|_| OwnerError::BadRequest("invalid question_id path parameter"))?;
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.len() > 128
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    {
        return Err(OwnerError::BadRequest("invalid question_id format"));
    }
    Ok(trimmed.to_string())
}

pub(crate) fn generate_question_id() -> Result<String, OwnerError> {
    let mut bytes = [0u8; 12];
    OsRng
        .try_fill_bytes(&mut bytes)
        .map_err(|_| OwnerError::Internal)?;
    let mut out = String::with_capacity(3 + bytes.len() * 2);
    out.push_str("aq_");
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{byte:02x}");
    }
    Ok(out)
}

fn derive_owner_operator_id(owner: &OwnerPrincipal) -> String {
    let base = owner.email.as_deref().unwrap_or(owner.subject.as_str());
    let cleaned: String = base
        .trim()
        .chars()
        .filter(|c| !c.is_control())
        .take(128)
        .collect();
    if cleaned.is_empty() {
        "owner".to_string()
    } else {
        cleaned
    }
}

fn validate_local_identifier(
    raw: Option<&str>,
    fallback: String,
    err_msg: &'static str,
) -> Result<String, OwnerError> {
    let Some(candidate) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(fallback);
    };
    if candidate.len() > MAX_QUESTION_ID_LEN
        || !candidate
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
    {
        return Err(OwnerError::BadRequest(err_msg));
    }
    Ok(candidate.to_string())
}

fn clean_bounded_text(
    ai_service: &WorkspaceAiService,
    raw: &str,
    max_chars: usize,
    empty_err: &'static str,
) -> Result<String, OwnerError> {
    if raw.contains('\0') {
        return Err(OwnerError::BadRequest(
            "question field contains invalid control characters",
        ));
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(OwnerError::BadRequest(empty_err));
    }
    let (redacted, _) = ai_service.redact_text(trimmed);
    let bounded: String = redacted.trim().chars().take(max_chars).collect();
    if bounded.is_empty() {
        return Err(OwnerError::BadRequest(empty_err));
    }
    Ok(bounded)
}

fn clean_optional_bounded_text(
    ai_service: &WorkspaceAiService,
    raw: Option<&str>,
    max_chars: usize,
) -> Result<Option<String>, OwnerError> {
    let Some(val) = raw else {
        return Ok(None);
    };
    if val.contains('\0') {
        return Err(OwnerError::BadRequest(
            "question field contains invalid control characters",
        ));
    }
    let trimmed = val.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let (redacted, _) = ai_service.redact_text(trimmed);
    let bounded: String = redacted.trim().chars().take(max_chars).collect();
    if bounded.is_empty() {
        Ok(None)
    } else {
        Ok(Some(bounded))
    }
}

pub(crate) fn validate_and_normalize_prompts(
    ai_service: &WorkspaceAiService,
    raw_prompts: &[WorkerAgentQuestionPromptInput],
) -> Result<Vec<AgentQuestionPrompt>, OwnerError> {
    if raw_prompts.is_empty() || raw_prompts.len() > MAX_QUESTIONS_PER_REQUEST {
        return Err(OwnerError::BadRequest(
            "questions must contain between 1 and 6 prompts",
        ));
    }

    let mut seen_q_ids = HashSet::with_capacity(raw_prompts.len());
    let mut prompts = Vec::with_capacity(raw_prompts.len());

    for (q_idx, raw_q) in raw_prompts.iter().enumerate() {
        let q_id = validate_local_identifier(
            raw_q.id.as_deref(),
            format!("q{}", q_idx + 1),
            "invalid question prompt id",
        )?;
        if !seen_q_ids.insert(q_id.clone()) {
            return Err(OwnerError::BadRequest("question prompt ids must be unique"));
        }

        let header = clean_optional_bounded_text(
            ai_service,
            raw_q.header.as_deref(),
            MAX_QUESTION_HEADER_CHARS,
        )?;
        let prompt = clean_bounded_text(
            ai_service,
            &raw_q.prompt,
            MAX_QUESTION_PROMPT_CHARS,
            "question prompt must not be empty",
        )?;

        if raw_q.options.len() > MAX_OPTIONS_PER_QUESTION {
            return Err(OwnerError::BadRequest(
                "each question may specify at most 8 options",
            ));
        }
        if raw_q.options.is_empty() && !raw_q.allow_custom {
            return Err(OwnerError::BadRequest(
                "question with no options must allow custom text answers",
            ));
        }

        let mut seen_opt_ids = HashSet::with_capacity(raw_q.options.len());
        let mut options = Vec::with_capacity(raw_q.options.len());
        for (o_idx, raw_opt) in raw_q.options.iter().enumerate() {
            let opt_id = validate_local_identifier(
                raw_opt.id.as_deref(),
                format!("opt{}", o_idx + 1),
                "invalid question option id",
            )?;
            if !seen_opt_ids.insert(opt_id.clone()) {
                return Err(OwnerError::BadRequest(
                    "option ids within a question must be unique",
                ));
            }
            let label = clean_bounded_text(
                ai_service,
                &raw_opt.label,
                MAX_OPTION_LABEL_CHARS,
                "option label must not be empty",
            )?;
            let description = clean_optional_bounded_text(
                ai_service,
                raw_opt.description.as_deref(),
                MAX_OPTION_DESCRIPTION_CHARS,
            )?;
            options.push(AgentQuestionOption {
                id: opt_id,
                label,
                description,
                recommended: raw_opt.recommended,
            });
        }

        prompts.push(AgentQuestionPrompt {
            id: q_id,
            header,
            prompt,
            multi_select: raw_q.multi_select,
            allow_custom: raw_q.allow_custom,
            options,
        });
    }

    Ok(prompts)
}

/// Builds a single structured [`AgentQuestionPrompt`] from `escalate_to_owner` fields.
pub(crate) fn build_escalation_question_prompt(
    question_text: &str,
    options: &[String],
    recommended_option: Option<&str>,
) -> Vec<AgentQuestionPrompt> {
    let rec_norm = recommended_option
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_lowercase);
    let mapped_options = options
        .iter()
        .enumerate()
        .map(|(idx, label)| {
            let is_recommended = rec_norm
                .as_deref()
                .is_some_and(|rec| rec == label.trim().to_ascii_lowercase());
            AgentQuestionOption {
                id: format!("opt{}", idx + 1),
                label: label.clone(),
                description: None,
                recommended: is_recommended,
            }
        })
        .collect();
    vec![AgentQuestionPrompt {
        id: "q1".to_string(),
        header: Some("Decision".to_string()),
        prompt: question_text.to_string(),
        multi_select: false,
        allow_custom: true,
        options: mapped_options,
    }]
}

/// Validates owner-submitted answers against the persisted prompts of `question`.
pub(crate) fn validate_agent_question_answers(
    ai_service: &WorkspaceAiService,
    question: &AgentQuestionItem,
    raw_answers: &[AgentQuestionAnswer],
    raw_note: Option<&str>,
) -> Result<(Vec<AgentQuestionAnswer>, Option<String>), OwnerError> {
    if raw_answers.is_empty() {
        return Err(OwnerError::BadRequest(
            "answers must contain at least one response",
        ));
    }

    let prompt_by_id: HashMap<&str, &AgentQuestionPrompt> = question
        .questions
        .iter()
        .map(|p| (p.id.as_str(), p))
        .collect();

    let mut seen_q_ids = HashSet::with_capacity(raw_answers.len());
    let mut normalized_answers = Vec::with_capacity(raw_answers.len());

    for raw_ans in raw_answers {
        let q_id = raw_ans.question_id.trim();
        let Some(prompt) = prompt_by_id.get(q_id) else {
            return Err(OwnerError::BadRequest(
                "answer references an unknown question_id",
            ));
        };
        if !seen_q_ids.insert(q_id.to_string()) {
            return Err(OwnerError::BadRequest(
                "duplicate answer submitted for the same question_id",
            ));
        }

        let valid_option_ids: HashSet<&str> =
            prompt.options.iter().map(|o| o.id.as_str()).collect();
        let mut selected_ids = Vec::with_capacity(raw_ans.selected_option_ids.len());
        let mut seen_sel = HashSet::with_capacity(raw_ans.selected_option_ids.len());
        for opt_id in &raw_ans.selected_option_ids {
            let trimmed = opt_id.trim();
            if !valid_option_ids.contains(trimmed) {
                return Err(OwnerError::BadRequest(
                    "selected_option_ids contains an unknown option id",
                ));
            }
            if seen_sel.insert(trimmed.to_string()) {
                selected_ids.push(trimmed.to_string());
            }
        }

        if !prompt.multi_select && selected_ids.len() > 1 {
            return Err(OwnerError::BadRequest(
                "single-select question accepts at most one selected option",
            ));
        }

        let custom_text = clean_optional_bounded_text(
            ai_service,
            raw_ans.custom_text.as_deref(),
            MAX_ANSWER_TEXT_CHARS,
        )?;
        if custom_text.is_some() && !prompt.allow_custom {
            return Err(OwnerError::BadRequest(
                "custom_text is not allowed for this question",
            ));
        }
        if selected_ids.is_empty() && custom_text.is_none() {
            return Err(OwnerError::BadRequest(
                "each answer must select at least one option or provide custom_text",
            ));
        }

        normalized_answers.push(AgentQuestionAnswer {
            question_id: q_id.to_string(),
            selected_option_ids: selected_ids,
            custom_text,
        });
    }

    if seen_q_ids.len() != question.questions.len() {
        return Err(OwnerError::BadRequest(
            "every prompt in this question must be answered",
        ));
    }

    let clean_note = clean_optional_bounded_text(ai_service, raw_note, MAX_ANSWER_TEXT_CHARS)?;

    Ok((normalized_answers, clean_note))
}

/// Formats owner answers into a crisp, human-readable message delivered back to `/chat` or `/comms`.
pub(crate) fn format_agent_question_answers(
    question: &AgentQuestionItem,
    answers: &[AgentQuestionAnswer],
    note: Option<&str>,
) -> String {
    let answer_by_id: HashMap<&str, &AgentQuestionAnswer> = answers
        .iter()
        .map(|a| (a.question_id.as_str(), a))
        .collect();

    let mut lines = Vec::new();
    lines.push(format!("Owner answered: {}", question.title));
    for prompt in &question.questions {
        let Some(ans) = answer_by_id.get(prompt.id.as_str()) else {
            continue;
        };
        let mut parts = Vec::new();
        if !ans.selected_option_ids.is_empty() {
            let labels: Vec<&str> = ans
                .selected_option_ids
                .iter()
                .map(|oid| {
                    prompt
                        .options
                        .iter()
                        .find(|o| o.id == *oid)
                        .map(|o| o.label.as_str())
                        .unwrap_or(oid.as_str())
                })
                .collect();
            parts.push(labels.join(", "));
        }
        if let Some(ref custom) = ans.custom_text {
            parts.push(custom.clone());
        }
        let heading = prompt
            .header
            .as_deref()
            .filter(|h| !h.trim().is_empty())
            .unwrap_or(prompt.prompt.as_str());
        lines.push(format!("- {}: {}", heading, parts.join(" — ")));
    }
    if let Some(note_text) = note.map(str::trim).filter(|s| !s.is_empty()) {
        lines.push(format!("Note: {note_text}"));
    }
    lines.join("\n")
}

/// Appends and publishes a `QuestionRequested` event on a `/chat` session stream.
pub(crate) async fn emit_chat_question_requested(
    owner: &OwnerService,
    chat_runtime: &ChatRuntimeEngine,
    org_id: &OrgId,
    session_id: &ChatSessionId,
    question: &AgentQuestionItem,
) {
    let backend = owner.backend();
    let ev = ChatTurnEvent::QuestionRequested {
        question_id: question.id.clone(),
        source_kind: question.source_kind.as_str().to_string(),
        comms_room_id: question
            .comms_room_id
            .as_ref()
            .map(|r| r.as_str().to_string()),
        comms_room_title: question.comms_room_title.clone(),
        title: question.title.clone(),
    };
    match backend
        .append_chat_event(&AppendChatEventInput {
            org_id: org_id.clone(),
            session_id: session_id.clone(),
            turn_id: None,
            event_type: ev.kind().as_str().to_string(),
            payload_json: ev.to_payload_json(),
            mark_needs_attention: true,
        })
        .await
    {
        Ok(persisted) => {
            let item = format_chat_event(persisted);
            if let Ok(Some(session_rec)) = backend.get_chat_session(org_id, session_id).await {
                chat_runtime.publish_session_and_org_event(
                    &session_rec,
                    &item,
                    "question_requested",
                );
            }
        }
        Err(err) => {
            tracing::warn!(
                org_id = %org_id,
                session_id = %session_id,
                question_id = %question.id,
                error = ?err,
                "failed to append question_requested event to chat session"
            );
        }
    }
}

/// Appends and publishes a `QuestionAnswered` event on a `/chat` session stream.
pub(crate) async fn emit_chat_question_answered(
    owner: &OwnerService,
    chat_runtime: &ChatRuntimeEngine,
    org_id: &OrgId,
    session_id: &ChatSessionId,
    question: &AgentQuestionItem,
) {
    let backend = owner.backend();
    let ev = ChatTurnEvent::QuestionAnswered {
        question_id: question.id.clone(),
        source_kind: question.source_kind.as_str().to_string(),
        comms_room_id: question
            .comms_room_id
            .as_ref()
            .map(|r| r.as_str().to_string()),
        status: question.status.as_str().to_string(),
    };
    match backend
        .append_chat_event(&AppendChatEventInput {
            org_id: org_id.clone(),
            session_id: session_id.clone(),
            turn_id: None,
            event_type: ev.kind().as_str().to_string(),
            payload_json: ev.to_payload_json(),
            mark_needs_attention: false,
        })
        .await
    {
        Ok(persisted) => {
            let answered_seq = persisted.seq;
            let item = format_chat_event(persisted);
            if let Ok(Some(session_rec)) = backend
                .clear_chat_session_attention_if_idle(org_id, session_id, answered_seq)
                .await
            {
                chat_runtime.publish_session_and_org_event(
                    &session_rec,
                    &item,
                    "question_answered",
                );
            }
        }
        Err(err) => {
            tracing::warn!(
                org_id = %org_id,
                session_id = %session_id,
                question_id = %question.id,
                error = ?err,
                "failed to append question_answered event to chat session"
            );
        }
    }
}

/// Synchronizes a linked `agent_questions` row when an owner resolves a legacy escalation
/// `DecisionCard` via `POST /api/v1/inbox/{card_id}/resolve`.
pub(crate) async fn sync_question_on_decision_card_resolved(
    owner: &OwnerService,
    chat_runtime: &ChatRuntimeEngine,
    comms_runtime: &CommsRuntimeEngine,
    operator_id: &str,
    record: &DecisionCardRecord,
) {
    if record.card.is_pending() {
        return;
    }
    let org_id = record.card.org_id();
    let card_id = record.card.id();
    let Ok(Some(question)) = owner
        .backend()
        .find_agent_question_by_escalation_card(org_id, card_id)
        .await
    else {
        return;
    };
    if question.status != AgentQuestionStatus::Pending {
        return;
    }

    let selected_label = record
        .inbox_metadata
        .get("resolution_selected_option")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let note = record
        .inbox_metadata
        .get("resolution_note")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let answers: Vec<AgentQuestionAnswer> = question
        .questions
        .iter()
        .map(|prompt| {
            let matched_opt_id = selected_label.and_then(|lbl| {
                prompt
                    .options
                    .iter()
                    .find(|o| o.label.eq_ignore_ascii_case(lbl))
                    .map(|o| o.id.clone())
            });
            let (selected_option_ids, custom_text) = if let Some(oid) = matched_opt_id {
                (vec![oid], None)
            } else {
                let fallback = selected_label
                    .map(str::to_string)
                    .or_else(|| note.clone())
                    .or_else(|| Some("Resolved in Decision Inbox".to_string()));
                (Vec::new(), fallback)
            };
            AgentQuestionAnswer {
                question_id: prompt.id.clone(),
                selected_option_ids,
                custom_text,
            }
        })
        .collect();

    let Ok(Some(updated)) = owner
        .backend()
        .answer_agent_question_atomic(org_id, &question.id, answers, note, operator_id, None)
        .await
    else {
        return;
    };

    if let Some(ref room_id) = updated.comms_room_id {
        let _ = comms_runtime
            .record_and_publish_event_pub(
                owner.backend().as_ref(),
                org_id,
                room_id,
                None,
                "question_answered",
                json!({
                    "question_id": updated.id,
                    "status": updated.status,
                    "question": updated,
                }),
            )
            .await;
    }
    if let Some(ref origin_sid) = updated.chat_session_id {
        emit_chat_question_answered(owner, chat_runtime, org_id, origin_sid, &updated).await;
    }
}

// ---------------------------------------------------------------------------
// HTTP Handlers
// ---------------------------------------------------------------------------

/// `POST /api/v1/worker/questions` — creates an inline structured question scoped strictly to the
/// caller's cryptographically bound `/chat` turn or `/comms` room turn and returns immediately.
#[utoipa::path(
    post,
    path = "/api/v1/worker/questions",
    tag = "worker",
    security(
        ("worker_bearer" = [])
    ),
    request_body = WorkerCreateAgentQuestionRequest,
    responses(
        (status = 201, description = "Question created and delivered to owner; worker should yield and wait", body = WorkerCreateAgentQuestionResponse),
        (status = 400, description = "Invalid question payload", body = ErrorResponse),
        (status = 401, description = "Worker bearer authentication required", body = ErrorResponse),
        (status = 403, description = "Token scope mismatch or worker not authorized for target chat/room", body = ErrorResponse),
        (status = 404, description = "Chat session or comms room not found", body = ErrorResponse),
        (status = 409, description = "Target chat session is archived or comms room is not active", body = ErrorResponse)
    )
)]
pub async fn worker_create_agent_question(
    State(state): State<AppState>,
    worker: WorkerPrincipal,
    payload: Result<Json<WorkerCreateAgentQuestionRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let req = parse_json(payload)?;

    let title = clean_bounded_text(
        &state.ai_chat,
        &req.title,
        MAX_QUESTION_TITLE_CHARS,
        "question title must not be empty",
    )?;
    let context = clean_optional_bounded_text(
        &state.ai_chat,
        req.context.as_deref(),
        MAX_QUESTION_CONTEXT_CHARS,
    )?;
    let prompts = validate_and_normalize_prompts(&state.ai_chat, &req.questions)?;

    let backend = state.owner.backend();
    let Some(agent) = backend.get_agent(&worker.org_id, &worker.agent_id).await? else {
        return Err(OwnerError::Forbidden("authenticated agent not found"));
    };
    if agent.status() != AgentStatus::Active {
        return Err(OwnerError::Forbidden("authenticated agent is not active"));
    }

    if let Some(ref bound_room_id) = worker.comms_room_id {
        if req.chat_session_id.is_some() {
            return Err(OwnerError::Forbidden(
                "comms room token cannot target a chat session",
            ));
        }
        if let Some(ref supplied_room_id) = req.room_id
            && supplied_room_id != bound_room_id
        {
            return Err(OwnerError::Forbidden(
                "worker token is scoped to a different communication room",
            ));
        }

        let Some(room) = backend
            .get_comms_room(&worker.org_id, bound_room_id)
            .await?
        else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        let participants = backend
            .list_comms_participants(&worker.org_id, bound_room_id)
            .await?;
        if !participants.iter().any(|p| p.agent_id == worker.agent_id) {
            return Err(OwnerError::Forbidden(
                "agent is not a participant in this room",
            ));
        }
        if room.status != CommsRoomStatus::Active {
            return Err(OwnerError::Conflict(
                "cannot ask a question in a non-active communication room",
            ));
        }

        let question_id = generate_question_id()?;
        let pause_reason = format!("Awaiting owner answer: {title}");
        let escalated = backend
            .escalate_comms_room(&EscalateCommsRoomInput {
                org_id: worker.org_id.clone(),
                room_id: bound_room_id.clone(),
                pause_reason,
                decision_card: None,
                inbox_metadata: json!({}),
            })
            .await?;

        if escalated.already_escalated {
            return Err(OwnerError::Conflict(
                "Room is already waiting for owner input",
            ));
        }

        let created = match backend
            .create_agent_question(CreateAgentQuestionRecord {
                id: question_id,
                org_id: worker.org_id.clone(),
                source_kind: AgentQuestionSourceKind::Comms,
                chat_session_id: room.parent_chat_session_id.clone(),
                comms_room_id: Some(bound_room_id.clone()),
                comms_room_title: Some(room.title.clone()),
                turn_id: worker
                    .comms_turn_id
                    .as_ref()
                    .map(|id| id.as_str().to_string()),
                escalation_card_id: None,
                asked_by_agent_id: worker.agent_id.clone(),
                asked_by_agent_name: agent.name().to_string(),
                title: title.clone(),
                context,
                questions: prompts,
            })
            .await
        {
            Ok(item) => item,
            Err(err) => {
                if let Err(rb_err) = backend
                    .revert_comms_room_direct_escalation(&worker.org_id, bound_room_id)
                    .await
                {
                    tracing::warn!(
                        org_id = %worker.org_id,
                        room_id = %bound_room_id,
                        error = ?rb_err,
                        "failed to roll back direct room escalation after create_agent_question error"
                    );
                }
                return Err(err);
            }
        };

        state.comms_runtime.mark_active_turn_room_action_pub(
            &worker.org_id,
            bound_room_id,
            worker.comms_turn_id.as_ref(),
        );
        let interrupt_msg = escalated
            .room
            .pause_reason
            .as_deref()
            .unwrap_or("Awaiting owner answer");
        let _ = state
            .comms_runtime
            .interrupt_room_turn_pub(
                &worker.org_id,
                bound_room_id,
                interrupt_msg,
                worker.comms_turn_id.as_ref(),
            )
            .await;

        let _ = state
            .comms_runtime
            .record_and_publish_event_pub(
                backend.as_ref(),
                &worker.org_id,
                bound_room_id,
                worker.comms_turn_id.clone(),
                "question_requested",
                json!({
                    "question_id": created.id,
                    "room_id": bound_room_id,
                    "status": escalated.room.status,
                    "question": created,
                }),
            )
            .await;

        if let Some(ref origin_sid) = room.parent_chat_session_id {
            emit_chat_question_requested(
                &state.owner,
                &state.chat_runtime,
                &worker.org_id,
                origin_sid,
                &created,
            )
            .await;
        }

        return Ok(no_store_json(
            StatusCode::CREATED,
            WorkerCreateAgentQuestionResponse {
                question_id: created.id,
                status: "awaiting_owner_answer".to_string(),
                source_kind: AgentQuestionSourceKind::Comms,
                chat_session_id: created.chat_session_id,
                comms_room_id: created.comms_room_id,
                instruction: AWAITING_OWNER_ANSWER_INSTRUCTION.to_string(),
            },
        ));
    }

    if let Some(ref bound_chat_id) = worker.chat_session_id {
        if req.room_id.is_some() {
            return Err(OwnerError::Forbidden(
                "chat session token cannot target a comms room",
            ));
        }
        if let Some(ref supplied_chat_id) = req.chat_session_id
            && supplied_chat_id != bound_chat_id
        {
            return Err(OwnerError::Forbidden(
                "worker token is scoped to a different chat session",
            ));
        }

        let Some(session) = backend
            .get_chat_session(&worker.org_id, bound_chat_id)
            .await?
        else {
            return Err(OwnerError::NotFound("chat session not found"));
        };
        if session.agent_id != worker.agent_id {
            return Err(OwnerError::Forbidden(
                "worker token does not match the target chat session agent",
            ));
        }
        if session.status != ChatSessionStatus::Active {
            return Err(OwnerError::Conflict(
                "cannot ask a question in an archived chat session",
            ));
        }

        let question_id = generate_question_id()?;
        let created = backend
            .create_agent_question(CreateAgentQuestionRecord {
                id: question_id,
                org_id: worker.org_id.clone(),
                source_kind: AgentQuestionSourceKind::Chat,
                chat_session_id: Some(bound_chat_id.clone()),
                comms_room_id: None,
                comms_room_title: None,
                turn_id: worker
                    .chat_turn_id
                    .as_ref()
                    .map(|id| id.as_str().to_string()),
                escalation_card_id: None,
                asked_by_agent_id: worker.agent_id.clone(),
                asked_by_agent_name: agent.name().to_string(),
                title,
                context,
                questions: prompts,
            })
            .await?;

        emit_chat_question_requested(
            &state.owner,
            &state.chat_runtime,
            &worker.org_id,
            bound_chat_id,
            &created,
        )
        .await;

        return Ok(no_store_json(
            StatusCode::CREATED,
            WorkerCreateAgentQuestionResponse {
                question_id: created.id,
                status: "awaiting_owner_answer".to_string(),
                source_kind: AgentQuestionSourceKind::Chat,
                chat_session_id: created.chat_session_id,
                comms_room_id: None,
                instruction: AWAITING_OWNER_ANSWER_INSTRUCTION.to_string(),
            },
        ));
    }

    Err(OwnerError::Forbidden(
        "inline ask_question requires a chat-scoped or comms-room-scoped worker token; ticket workers must use dispatch_ask_question",
    ))
}

/// `POST /api/v1/questions/{question_id}/answer` — validates and records the owner's answers
/// atomically (`409 Conflict` if already answered or dismissed), delivers them to the originating
/// `/chat` session or `/comms` room, and resumes agent execution.
#[utoipa::path(
    post,
    path = "/api/v1/questions/{question_id}/answer",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("question_id" = String, Path, description = "Inline agent question identifier"),
        CommsOrgQuery
    ),
    request_body = AnswerAgentQuestionRequest,
    responses(
        (status = 200, description = "Question answered and delivered back to the agent", body = AgentQuestionItem),
        (status = 400, description = "Invalid answer payload", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Question or organization not found", body = ErrorResponse),
        (status = 409, description = "Question has already been answered or dismissed", body = ErrorResponse)
    )
)]
pub async fn answer_agent_question(
    State(state): State<AppState>,
    owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<CommsOrgQuery>, QueryRejection>,
    payload: Result<Json<AnswerAgentQuestionRequest>, JsonRejection>,
) -> Result<Response, OwnerError> {
    let question_id = parse_question_id(path)?;
    let query = parse_query(query)?;
    let req = parse_json(payload)?;

    let Some((org_id, _)) = state.owner.resolve_org(query.org_id.as_deref()).await? else {
        return Err(OwnerError::NotFound("question not found"));
    };

    let backend = state.owner.backend();
    let Some(existing) = backend.get_agent_question(&org_id, &question_id).await? else {
        return Err(OwnerError::NotFound("question not found"));
    };
    if existing.status != AgentQuestionStatus::Pending {
        return Err(OwnerError::Conflict(
            "question has already been answered or dismissed",
        ));
    }

    // Pre-validate target room / chat session state BEFORE atomically settling the question so
    // closed rooms or archived chats fail cleanly with `409 Conflict` while preserving state.
    match existing.source_kind {
        AgentQuestionSourceKind::Comms => {
            let Some(ref room_id) = existing.comms_room_id else {
                return Err(OwnerError::NotFound("comms room not found"));
            };
            let Some(room) = backend.get_comms_room(&org_id, room_id).await? else {
                return Err(OwnerError::NotFound("comms room not found"));
            };
            if room.status.is_closed() {
                return Err(OwnerError::Conflict(
                    "cannot answer a question in a closed communication room",
                ));
            }
        }
        AgentQuestionSourceKind::Chat => {
            let Some(ref session_id) = existing.chat_session_id else {
                return Err(OwnerError::NotFound("chat session not found"));
            };
            let Some(session) = backend.get_chat_session(&org_id, session_id).await? else {
                return Err(OwnerError::NotFound("chat session not found"));
            };
            if session.status != ChatSessionStatus::Active {
                return Err(OwnerError::Conflict(
                    "cannot answer a question in an archived chat session",
                ));
            }
            let Some(agent) = backend.get_agent(&org_id, &session.agent_id).await? else {
                return Err(OwnerError::Conflict(
                    "cannot answer a question while the chat agent is unavailable",
                ));
            };
            if agent.status() != AgentStatus::Active {
                return Err(OwnerError::Conflict(
                    "cannot answer a question while the chat agent is paused or disabled",
                ));
            }
        }
    }

    let (validated_answers, clean_note) = validate_agent_question_answers(
        &state.ai_chat,
        &existing,
        &req.answers,
        req.note.as_deref(),
    )?;

    // Format and validate the combined delivery message length BEFORE atomically settling the
    // question so an oversized response fails cleanly with `400 Bad Request` while leaving the
    // question `pending` for the owner to shorten and retry without hitting `409 Conflict`.
    let formatted_answers =
        format_agent_question_answers(&existing, &validated_answers, clean_note.as_deref());
    let (redacted_formatted, _) = state.ai_chat.redact_text(&formatted_answers);
    if formatted_answers.len() > MAX_FORMATTED_ANSWER_BYTES
        || redacted_formatted.trim().len() > MAX_FORMATTED_ANSWER_BYTES
    {
        return Err(OwnerError::BadRequest(
            "formatted answer exceeds the 8192-byte message delivery limit; please shorten your response and retry",
        ));
    }

    let operator_id = derive_owner_operator_id(&owner);
    // Settle any linked escalation `DecisionCard` and `agent_questions` atomically in one
    // transaction so a concurrent `POST /api/v1/inbox/{card_id}/resolve` serializes cleanly on the
    // card lock without diverging state or stranding a pending question on crash/error.
    let linked_card =
        existing
            .escalation_card_id
            .as_ref()
            .map(|card_id| LinkedEscalationCardResolution {
                card_id: card_id.clone(),
                input: build_escalation_card_resolution_input(
                    &existing,
                    &validated_answers,
                    clean_note.as_deref(),
                    &formatted_answers,
                    &operator_id,
                ),
            });
    let resolved_escalation_card = linked_card.is_some();

    let Some(updated) = backend
        .answer_agent_question_atomic(
            &org_id,
            &question_id,
            validated_answers.clone(),
            clean_note.clone(),
            &operator_id,
            linked_card.as_ref(),
        )
        .await?
    else {
        return Err(OwnerError::Conflict(
            "question has already been answered or dismissed",
        ));
    };

    match updated.source_kind {
        AgentQuestionSourceKind::Chat => {
            if let Some(ref session_id) = updated.chat_session_id {
                match state
                    .chat_runtime
                    .enqueue_bridge_followup_turn(
                        &state.owner,
                        &state.auth,
                        &state.ai_chat,
                        &org_id,
                        session_id,
                        formatted_answers,
                    )
                    .await
                {
                    Ok(Some(_)) => {}
                    Ok(None) => {
                        tracing::warn!(
                            org_id = %org_id,
                            session_id = %session_id,
                            question_id = %updated.id,
                            "chat session or agent became unavailable while enqueueing follow-up turn; reopening question"
                        );
                        let _ = backend
                            .reopen_agent_question_after_delivery_error(&org_id, &updated.id)
                            .await;
                        return Err(OwnerError::Conflict(
                            "chat session or agent is no longer active; question kept pending",
                        ));
                    }
                    Err(err) => {
                        tracing::warn!(
                            org_id = %org_id,
                            session_id = %session_id,
                            question_id = %updated.id,
                            error = ?err,
                            "failed to enqueue follow-up chat turn after answering inline question; reopening question"
                        );
                        let _ = backend
                            .reopen_agent_question_after_delivery_error(&org_id, &updated.id)
                            .await;
                        return Err(err);
                    }
                }

                emit_chat_question_answered(
                    &state.owner,
                    &state.chat_runtime,
                    &org_id,
                    session_id,
                    &updated,
                )
                .await;
            }
        }
        AgentQuestionSourceKind::Comms => {
            if let Some(ref room_id) = updated.comms_room_id {
                if let Err(err) = deliver_comms_question_outcome(
                    &state,
                    &org_id,
                    room_id,
                    &updated,
                    formatted_answers,
                    true,
                )
                .await
                {
                    tracing::warn!(
                        org_id = %org_id,
                        room_id = %room_id,
                        question_id = %updated.id,
                        error = ?err,
                        "failed to post owner question answer back into comms room"
                    );
                    let room_closed_or_missing = matches!(
                        err,
                        OwnerError::Conflict(COMMS_ERR_ROOM_CLOSED) | OwnerError::NotFound(_)
                    );
                    if !resolved_escalation_card || room_closed_or_missing {
                        let reverted = backend
                            .reopen_agent_question_after_delivery_error(&org_id, &updated.id)
                            .await
                            .ok()
                            .flatten();
                        if let Some(ref dismissed) = reverted
                            && dismissed.status == AgentQuestionStatus::Dismissed
                        {
                            let _ = state
                                .comms_runtime
                                .record_and_publish_event_pub(
                                    backend.as_ref(),
                                    &org_id,
                                    room_id,
                                    None,
                                    "question_answered",
                                    json!({
                                        "question_id": dismissed.id,
                                        "status": dismissed.status,
                                        "question": dismissed,
                                    }),
                                )
                                .await;
                            if let Some(ref origin_sid) = dismissed.chat_session_id {
                                emit_chat_question_answered(
                                    &state.owner,
                                    &state.chat_runtime,
                                    &org_id,
                                    origin_sid,
                                    dismissed,
                                )
                                .await;
                            }
                        }
                    }
                    return Err(err);
                }

                let _ = state
                    .comms_runtime
                    .record_and_publish_event_pub(
                        backend.as_ref(),
                        &org_id,
                        room_id,
                        None,
                        "question_answered",
                        json!({
                            "question_id": updated.id,
                            "status": updated.status,
                            "question": updated,
                        }),
                    )
                    .await;
            }

            if let Some(ref origin_sid) = updated.chat_session_id {
                emit_chat_question_answered(
                    &state.owner,
                    &state.chat_runtime,
                    &org_id,
                    origin_sid,
                    &updated,
                )
                .await;
            }
        }
    }

    Ok(no_store_json(StatusCode::OK, updated))
}

/// `POST /api/v1/questions/{question_id}/dismiss` — atomically dismisses a pending inline agent
/// question (`409 Conflict` if already answered or dismissed) and emits `question_answered`.
#[utoipa::path(
    post,
    path = "/api/v1/questions/{question_id}/dismiss",
    tag = "owner",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("question_id" = String, Path, description = "Inline agent question identifier"),
        CommsOrgQuery
    ),
    responses(
        (status = 200, description = "Question dismissed", body = AgentQuestionItem),
        (status = 400, description = "Invalid question_id or query parameters", body = ErrorResponse),
        (status = 401, description = "Owner authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse),
        (status = 404, description = "Question or organization not found", body = ErrorResponse),
        (status = 409, description = "Question has already been answered or dismissed", body = ErrorResponse)
    )
)]
pub async fn dismiss_agent_question(
    State(state): State<AppState>,
    owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<CommsOrgQuery>, QueryRejection>,
) -> Result<Response, OwnerError> {
    let question_id = parse_question_id(path)?;
    let query = parse_query(query)?;

    let Some((org_id, _)) = state.owner.resolve_org(query.org_id.as_deref()).await? else {
        return Err(OwnerError::NotFound("question not found"));
    };

    let backend = state.owner.backend();
    let Some(existing) = backend.get_agent_question(&org_id, &question_id).await? else {
        return Err(OwnerError::NotFound("question not found"));
    };
    if existing.status != AgentQuestionStatus::Pending {
        return Err(OwnerError::Conflict(
            "question has already been answered or dismissed",
        ));
    }

    let operator_id = derive_owner_operator_id(&owner);
    // Settle any linked escalation `DecisionCard` and `agent_questions` atomically in one
    // transaction so a concurrent `/inbox/{card_id}/resolve` serializes cleanly on the card lock.
    let linked_card =
        existing
            .escalation_card_id
            .as_ref()
            .map(|card_id| LinkedEscalationCardResolution {
                card_id: card_id.clone(),
                input: ResolveDecisionCardInput {
                    action: InboxResolutionAction::RequestChanges,
                    selected_option: None,
                    note: Some("Owner dismissed inline question.".to_string()),
                    terminal_outcome: None,
                    operator_id: operator_id.clone(),
                },
            });

    let Some(updated) = backend
        .dismiss_agent_question_atomic(&org_id, &question_id, &operator_id, linked_card.as_ref())
        .await?
    else {
        return Err(OwnerError::Conflict(
            "question has already been answered or dismissed",
        ));
    };

    if let Some(ref room_id) = updated.comms_room_id {
        let _ = state
            .comms_runtime
            .record_and_publish_event_pub(
                backend.as_ref(),
                &org_id,
                room_id,
                None,
                "question_answered",
                json!({
                    "question_id": updated.id,
                    "status": updated.status,
                    "question": updated,
                }),
            )
            .await;

        if updated.source_kind == AgentQuestionSourceKind::Comms {
            let dismissal_note = format!("Owner dismissed inline question: {}", updated.title);
            if let Err(err) = deliver_comms_question_outcome(
                &state,
                &org_id,
                room_id,
                &updated,
                dismissal_note,
                false,
            )
            .await
            {
                tracing::warn!(
                    org_id = %org_id,
                    room_id = %room_id,
                    question_id = %updated.id,
                    error = ?err,
                    "failed to post owner question dismissal back into comms room"
                );
            }
        }
    }

    if let Some(ref session_id) = updated.chat_session_id {
        emit_chat_question_answered(
            &state.owner,
            &state.chat_runtime,
            &org_id,
            session_id,
            &updated,
        )
        .await;
    }

    Ok(no_store_json(StatusCode::OK, updated))
}

/// Maps inline question answers onto the exact [`ResolveDecisionCardInput`] action so option 2+
/// choices record `ChooseAlternative` with the chosen label and custom-text-only answers record
/// `selected_option: None` without falsely selecting option 1.
fn build_escalation_card_resolution_input(
    question: &AgentQuestionItem,
    answers: &[AgentQuestionAnswer],
    clean_note: Option<&str>,
    formatted_answers: &str,
    operator_id: &str,
) -> ResolveDecisionCardInput {
    let primary_prompt = question.questions.first();
    let primary_answer =
        primary_prompt.and_then(|prompt| answers.iter().find(|ans| ans.question_id == prompt.id));

    let selected_labels: Vec<&str> = match (primary_prompt, primary_answer) {
        (Some(prompt), Some(ans)) => ans
            .selected_option_ids
            .iter()
            .filter_map(|oid| {
                prompt
                    .options
                    .iter()
                    .find(|opt| opt.id == *oid)
                    .map(|opt| opt.label.as_str())
            })
            .collect(),
        _ => Vec::new(),
    };

    let custom_text = primary_answer
        .and_then(|ans| ans.custom_text.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let extra_note: Option<String> = match (custom_text, clean_note) {
        (Some(custom), Some(note)) => Some(format!("{custom}\nNote: {note}")),
        (Some(custom), None) => Some(custom.to_string()),
        (None, Some(note)) => Some(note.to_string()),
        (None, None) => None,
    };

    if selected_labels.len() == 1 {
        let chosen_label = selected_labels[0];
        let first_option_label = primary_prompt
            .and_then(|p| p.options.first())
            .map(|o| o.label.as_str());
        if first_option_label == Some(chosen_label) {
            return ResolveDecisionCardInput {
                action: InboxResolutionAction::Accept,
                selected_option: None,
                note: extra_note.or_else(|| Some(formatted_answers.to_string())),
                terminal_outcome: None,
                operator_id: operator_id.to_string(),
            };
        }
        return ResolveDecisionCardInput {
            action: InboxResolutionAction::ChooseAlternative,
            selected_option: Some(chosen_label.to_string()),
            note: extra_note,
            terminal_outcome: None,
            operator_id: operator_id.to_string(),
        };
    }

    ResolveDecisionCardInput {
        action: InboxResolutionAction::RequestChanges,
        selected_option: None,
        note: Some(extra_note.unwrap_or_else(|| formatted_answers.to_string())),
        terminal_outcome: None,
        operator_id: operator_id.to_string(),
    }
}

/// Posts an answered or dismissed `Comms` question outcome back to its room while preserving any
/// newer blocking escalation or pending room question.
async fn deliver_comms_question_outcome(
    state: &AppState,
    org_id: &OrgId,
    room_id: &RoomId,
    question: &AgentQuestionItem,
    content: String,
    wake_asking_agent: bool,
) -> Result<(), OwnerError> {
    let backend = state.owner.backend();
    let Some(room) = backend.get_comms_room(org_id, room_id).await? else {
        return Err(OwnerError::NotFound("comms room not found"));
    };
    if room.status.is_closed() {
        return Err(OwnerError::Conflict(COMMS_ERR_ROOM_CLOSED));
    }

    let (should_resume, expected_escalation_card_id, require_no_escalation_card) =
        if let Some(ref cid) = question.escalation_card_id {
            let matches_blocking_card = matches!(
                room.status,
                CommsRoomStatus::NeedsOwnerInput | CommsRoomStatus::Paused
            ) && room.escalation_card_id.as_ref() == Some(cid);
            (
                matches_blocking_card,
                matches_blocking_card.then(|| cid.clone()),
                false,
            )
        } else {
            let has_other_pending = backend
                .list_agent_questions_for_room(org_id, room_id)
                .await?
                .iter()
                .any(|q| q.status == AgentQuestionStatus::Pending && q.id != question.id);
            let can_resume = room.status == CommsRoomStatus::NeedsOwnerInput
                && room.escalation_card_id.is_none()
                && !has_other_pending;
            (can_resume, None, can_resume)
        };

    let mentions = if wake_asking_agent && (should_resume || room.status == CommsRoomStatus::Active)
    {
        resolve_active_room_mentions(
            backend.as_ref(),
            org_id,
            room_id,
            &question.asked_by_agent_id,
        )
        .await
    } else {
        Vec::new()
    };

    match state
        .comms_runtime
        .post_message_internal_pub(
            &state.owner,
            &state.auth,
            &state.ai_chat,
            &state.chat_runtime,
            &state.hosts,
            org_id,
            room_id,
            CommsMessageSenderKind::Owner,
            None,
            None,
            content.clone(),
            mentions,
            should_resume,
            expected_escalation_card_id,
            require_no_escalation_card,
            !should_resume,
        )
        .await
    {
        Ok(_) => Ok(()),
        Err(OwnerError::Conflict(COMMS_ERR_ESCALATION_CARD_MISMATCH)) if should_resume => {
            // A newer escalation card or pending room question raced in before the room lock;
            // still record the owner's response in the transcript without clearing the newer
            // blocking escalation.
            state
                .comms_runtime
                .post_message_internal_pub(
                    &state.owner,
                    &state.auth,
                    &state.ai_chat,
                    &state.chat_runtime,
                    &state.hosts,
                    org_id,
                    room_id,
                    CommsMessageSenderKind::Owner,
                    None,
                    None,
                    content,
                    Vec::new(),
                    false,
                    None,
                    false,
                    true,
                )
                .await
                .map(|_| ())
        }
        Err(err) => Err(err),
    }
}

async fn resolve_active_room_mentions(
    backend: &dyn super::backend::OwnerBackend,
    org_id: &OrgId,
    room_id: &RoomId,
    preferred_agent_id: &dispatch_core::AgentId,
) -> Vec<dispatch_core::AgentId> {
    let Ok(participants) = backend.list_comms_participants(org_id, room_id).await else {
        return Vec::new();
    };
    let Ok(agents) = backend.list_agents_for_org(org_id).await else {
        return Vec::new();
    };
    let is_active = |aid: &dispatch_core::AgentId| {
        participants.iter().any(|p| &p.agent_id == aid)
            && agents
                .iter()
                .any(|a| a.id() == aid && a.status() == AgentStatus::Active)
    };
    if is_active(preferred_agent_id) {
        return vec![preferred_agent_id.clone()];
    }
    participants
        .iter()
        .map(|p| &p.agent_id)
        .find(|aid| is_active(aid))
        .cloned()
        .into_iter()
        .collect()
}
