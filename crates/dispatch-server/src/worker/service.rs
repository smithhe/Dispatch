//! Core [`WorkerService`] orchestration for `/api/v1/worker/tasks/{ticket_id}/*`.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use chrono::Utc;
use dispatch_core::{
    ActionType, Agent, AgentStatus, DecisionCard, DecisionCardId, DecisionCardKind,
    ExecutionGuardrailStatus, ExecutionGuardrails, ExecutionOutcome, OrgId, ProductPolicy,
    ProjectGuardrailStatus, ProjectGuardrails, PullRequestRef, ReviewGate, ReviewPolicy,
    ScopeCheck, StopScope, TicketId, TicketStage, TicketWorkflow,
};
use serde_json::{Map, Value};

use crate::auth::WorkerPrincipal;
use crate::auth::crypto::generate_public_id;
use crate::db::{
    PendingQuestionRecord, PendingQuestionStatus, ProjectRecord, ProjectStatus, TicketRecord,
};
use crate::storage::{ArtifactPayload, ArtifactScope, ArtifactStore, PutArtifactRequest, Redactor};
use crate::writing::{
    AttributionContext, AudienceScope, HumanChannel, PipelineOutcome, WritingPipeline,
    WritingRequest, append_fallback_tag,
};

pub use crate::writing::DEFAULT_DECISION_CARD_WRITING_TIMEOUT;

use super::backend::{ActiveExecutionSnapshot, WorkerBackend, WorkerProgressEntry};
use super::types::*;
use super::validation::*;
use super::{MAX_WORKER_ARTIFACT_BODY_BYTES, REVIEW_GATE_CONFLICT_MSG, WorkerError};

/// Core orchestration service backing `/api/v1/worker/tasks/{ticket_id}/*`.
#[derive(Clone)]
pub struct WorkerService {
    backend: Arc<dyn WorkerBackend>,
    artifacts: Option<Arc<ArtifactStore>>,
    writing_pipeline: Option<Arc<WritingPipeline>>,
    writing_timeout: Option<Duration>,
}

impl WorkerService {
    pub fn new(backend: Arc<dyn WorkerBackend>, artifacts: Option<Arc<ArtifactStore>>) -> Self {
        Self {
            backend,
            artifacts,
            writing_pipeline: None,
            writing_timeout: None,
        }
    }

    /// Attaches an optional human-facing [`WritingPipeline`] used when formatting operator-facing
    /// Decision Inbox cards (`AudienceScope::HumanFacing(HumanChannel::DecisionInboxCard)`).
    /// Internal worker progress notes and agent-to-agent consultations remain strictly exempt.
    pub fn with_writing_pipeline(mut self, pipeline: Arc<WritingPipeline>) -> Self {
        self.writing_pipeline = Some(pipeline);
        self
    }

    /// Overrides the bounded synchronous timeout budget used for Decision Inbox writing refinement
    /// (defaults to `pipeline.config().decision_card_timeout`, clamped to `total_timeout`).
    pub fn with_writing_timeout(mut self, timeout: Duration) -> Self {
        if !timeout.is_zero() {
            self.writing_timeout = Some(timeout);
        }
        self
    }

    pub fn backend(&self) -> &Arc<dyn WorkerBackend> {
        &self.backend
    }

    pub fn artifacts(&self) -> Option<&Arc<ArtifactStore>> {
        self.artifacts.as_ref()
    }

    pub fn writing_pipeline(&self) -> Option<&Arc<WritingPipeline>> {
        self.writing_pipeline.as_ref()
    }

    /// `GET /api/v1/worker/tasks/{ticket_id}/context`
    pub async fn get_task_context(
        &self,
        principal: &WorkerPrincipal,
        ticket_id: &TicketId,
    ) -> Result<WorkerTaskContextResponse, WorkerError> {
        if principal.is_comms_room_scoped() {
            return Err(WorkerError::Forbidden(
                "comms room token cannot read ticket task context",
            ));
        }
        let (ticket, _agent, active_execution) =
            self.authorize_ticket(principal, ticket_id).await?;
        let project = self
            .backend
            .get_project(&principal.org_id, &ticket.project_id)
            .await?
            .ok_or(WorkerError::NotFound)?;

        let product_policy = self
            .backend
            .get_product_policy(&principal.org_id, &ticket.product_id)
            .await?;
        let project_scope = self
            .backend
            .get_project_scope(&principal.org_id, &ticket.project_id)
            .await?;
        let subtask_scope = self
            .backend
            .get_subtask_scope(&principal.org_id, &ticket.id)
            .await?;

        let effective_scope = resolve_effective_scope(
            subtask_scope.as_ref(),
            project_scope.as_ref(),
            product_policy.as_ref(),
        );
        let execution_guardrails = product_policy
            .as_ref()
            .map_or_else(ExecutionGuardrails::default, |p| p.execution_guardrails);
        let product_project_guardrails = product_policy
            .as_ref()
            .map_or_else(ProjectGuardrails::default, |p| p.project_guardrails);
        let project_guardrails = crate::owner::backend::effective_project_guardrails(
            self.backend
                .get_project_guardrails(&principal.org_id, &project.id)
                .await?,
            product_project_guardrails,
        );

        let directives = self
            .build_directives(
                &principal.org_id,
                &ticket,
                &project,
                active_execution.as_ref(),
                execution_guardrails,
                project_guardrails,
            )
            .await?;

        let pending_questions = self
            .backend
            .list_pending_questions_for_ticket(&principal.org_id, &ticket.id)
            .await?
            .iter()
            .map(WorkerPendingQuestionSummary::from)
            .collect();

        Ok(WorkerTaskContextResponse {
            ticket: WorkerTicketSummary::from(&ticket),
            project: WorkerProjectSummary {
                id: project.id,
                title: project.title,
                description: project.description,
                status: project.status.into(),
                usage: project.usage,
            },
            effective_scope,
            subtask_scope,
            project_scope,
            execution_guardrails,
            project_guardrails,
            active_execution_id: active_execution
                .as_ref()
                .map(|snap| snap.record.execution_id().clone()),
            active_execution_outcome: active_execution.as_ref().map(|snap| snap.record.outcome()),
            directives,
            pending_questions,
        })
    }

    /// `POST /api/v1/worker/tasks/{ticket_id}/progress`
    ///
    /// Always permitted while a stop/hold directive is active so workers receive immediate
    /// `should_stop` directives on their next heartbeat.
    pub async fn report_progress(
        &self,
        principal: &WorkerPrincipal,
        ticket_id: &TicketId,
        req: WorkerProgressRequest,
    ) -> Result<WorkerProgressResponse, WorkerError> {
        if principal.is_comms_room_scoped() {
            return Err(WorkerError::Forbidden(
                "comms room token cannot report ticket execution progress",
            ));
        }
        let note = validate_non_empty_bounded(&req.note, MAX_NOTE_LEN, "progress note is invalid")?;
        if req.elapsed_secs_delta < 0 || req.elapsed_secs_delta > MAX_ELAPSED_DELTA_SECS {
            return Err(WorkerError::BadRequest(
                "elapsed_secs_delta must be between 0 and 86400 seconds",
            ));
        }
        if let Some(pct) = req.percent_complete
            && pct > 100
        {
            return Err(WorkerError::BadRequest(
                "percent_complete must be between 0 and 100",
            ));
        }
        let idempotency_key = req
            .idempotency_key
            .as_deref()
            .map(validate_idempotency_key)
            .transpose()?;

        let (ticket, _agent, active_execution) =
            self.authorize_ticket(principal, ticket_id).await?;
        let execution_id =
            resolve_execution_id(req.execution_id.as_ref(), active_execution.as_ref())?;

        let recorded_at = Utc::now();
        let updated_usage = self
            .backend
            .record_progress(
                &principal.org_id,
                &ticket.project_id,
                WorkerProgressEntry {
                    ticket_id: ticket.id.clone(),
                    execution_id: execution_id.clone(),
                    agent_id: principal.agent_id.clone(),
                    note: note.to_string(),
                    elapsed_secs_delta: req.elapsed_secs_delta,
                    percent_complete: req.percent_complete,
                    idempotency_key,
                    recorded_at,
                },
            )
            .await?;

        let mut project = self
            .backend
            .get_project(&principal.org_id, &ticket.project_id)
            .await?
            .ok_or(WorkerError::NotFound)?;
        project.usage = updated_usage;

        let product_policy = self
            .backend
            .get_product_policy(&principal.org_id, &ticket.product_id)
            .await?;
        let execution_guardrails = product_policy
            .as_ref()
            .map_or_else(ExecutionGuardrails::default, |p| p.execution_guardrails);
        let product_project_guardrails = product_policy
            .as_ref()
            .map_or_else(ProjectGuardrails::default, |p| p.project_guardrails);
        let project_guardrails = crate::owner::backend::effective_project_guardrails(
            self.backend
                .get_project_guardrails(&principal.org_id, &project.id)
                .await?,
            product_project_guardrails,
        );

        let refreshed_execution = self
            .backend
            .get_active_execution_for_ticket(&principal.org_id, &ticket.id)
            .await?;
        let directives = self
            .build_directives(
                &principal.org_id,
                &ticket,
                &project,
                refreshed_execution.as_ref(),
                execution_guardrails,
                project_guardrails,
            )
            .await?;

        Ok(WorkerProgressResponse {
            ticket_id: ticket.id,
            execution_id,
            recorded_at,
            project_usage: updated_usage,
            directives,
        })
    }

    /// `POST /api/v1/worker/tasks/{ticket_id}/questions`
    ///
    /// Intentionally permitted even when a stop/hold directive is active so a halted worker can
    /// escalate a final clarification question to the operator's Decision Inbox.
    pub async fn ask_question(
        &self,
        principal: &WorkerPrincipal,
        ticket_id: &TicketId,
        req: WorkerAskQuestionRequest,
    ) -> Result<WorkerAskQuestionResponse, WorkerError> {
        if principal.is_comms_room_scoped() {
            return Err(WorkerError::Forbidden(
                "comms room token cannot submit ticket clarification questions; use room escalation",
            ));
        }
        let question_text =
            validate_non_empty_bounded(&req.question, MAX_NOTE_LEN, "question is invalid")?;
        if req.options.len() > MAX_OPTIONS_COUNT {
            return Err(WorkerError::BadRequest("too many question options"));
        }
        let mut options = Vec::with_capacity(req.options.len());
        for opt in &req.options {
            let clean = validate_non_empty_bounded(opt, MAX_TITLE_LEN, "option is invalid")?;
            options.push(clean.to_string());
        }

        let explicit_title = match req.title.as_deref() {
            Some(raw) => Some(
                validate_non_empty_bounded(raw, MAX_TITLE_LEN, "title is invalid")?.to_string(),
            ),
            None => None,
        };

        let (ticket, _agent, active_execution) =
            self.authorize_ticket(principal, ticket_id).await?;
        let execution_id =
            resolve_execution_id(req.execution_id.as_ref(), active_execution.as_ref())?;

        // Run prose refinement + Decision Inbox card persistence inside a detached task and await
        // its `oneshot` result so normal callers receive `201 Created` AND an HTTP client timeout
        // or disconnect mid-refinement still guarantees the urgent Decision Inbox card + pending
        // question are durably persisted.
        let backend = Arc::clone(&self.backend);
        let writing_pipeline = self.writing_pipeline.clone();
        let writing_timeout = self.writing_timeout;
        let org_id = principal.org_id.clone();
        let agent_id = principal.agent_id.clone();
        let question_owned = question_text.to_string();
        let (tx, rx) = tokio::sync::oneshot::channel();

        tokio::spawn(async move {
            let result = async move {
                let final_question = if let Some(ref pipeline) = writing_pipeline {
                    let sync_timeout =
                        writing_timeout.unwrap_or(pipeline.config().decision_card_timeout);
                    let writing_req = WritingRequest::new(
                        question_owned.clone(),
                        AudienceScope::HumanFacing(HumanChannel::DecisionInboxCard),
                    )
                    .with_attribution(
                        AttributionContext::for_agent(agent_id.clone())
                            .with_ticket(ticket.id.clone()),
                    )
                    .with_max_output_bytes(MAX_NOTE_LEN)
                    .with_timeout_override(sync_timeout);
                    match pipeline.process(writing_req).await {
                        PipelineOutcome::Refined { text, .. } if text.len() <= MAX_NOTE_LEN => text,
                        PipelineOutcome::Refined { .. } => {
                            let safe_orig = pipeline.redact_text(&question_owned);
                            let tag = pipeline.config().sanitized_fallback_tag();
                            append_fallback_tag(&safe_orig, &tag).0
                        }
                        PipelineOutcome::FallbackApplied { text, .. }
                        | PipelineOutcome::Exempt { text } => text,
                    }
                } else {
                    question_owned
                };

                // Scrub any secrets in caller-supplied explicit titles (including pipeline-wide
                // extra secrets when a writing pipeline is configured) before persisting.
                let safe_explicit_title = explicit_title.map(|raw| {
                    let scrubbed = if let Some(ref pipeline) = writing_pipeline {
                        pipeline.redact_text(&raw)
                    } else {
                        let redaction = Redactor::new().redact_str(&raw);
                        redaction
                            .redacted_str()
                            .map(str::to_string)
                            .unwrap_or_else(|_| {
                                String::from_utf8_lossy(&redaction.redacted_bytes).into_owned()
                            })
                    };
                    truncate_str(scrubbed.trim(), MAX_TITLE_LEN)
                });

                let title = safe_explicit_title
                    .filter(|t| !t.is_empty())
                    .unwrap_or_else(|| default_question_title(&final_question));

                let now = Utc::now();
                let card_id = DecisionCardId::new(
                    generate_public_id("crd_", 12).map_err(|_| WorkerError::Internal)?,
                )
                .map_err(|_| WorkerError::Internal)?;
                let question_id =
                    generate_public_id("qst_", 12).map_err(|_| WorkerError::Internal)?;

                let card = DecisionCard::new(
                    card_id.clone(),
                    org_id.clone(),
                    ticket.product_id.clone(),
                    title,
                    DecisionCardKind::ClarificationQuestion {
                        question: final_question.clone(),
                        options: options.clone(),
                    },
                )
                .map_err(|_| WorkerError::BadRequest("invalid clarification decision card"))?
                .with_context(
                    Some(ticket.project_id.clone()),
                    Some(ticket.id.clone()),
                    Some(agent_id.clone()),
                )
                .map_err(|_| WorkerError::Internal)?;

                let pending_question = PendingQuestionRecord {
                    id: question_id.clone(),
                    org_id,
                    product_id: ticket.product_id.clone(),
                    project_id: Some(ticket.project_id.clone()),
                    ticket_id: Some(ticket.id.clone()),
                    execution_id,
                    decision_card_id: Some(card_id.clone()),
                    asked_by: Some(agent_id),
                    question: final_question,
                    options,
                    status: PendingQuestionStatus::Pending,
                    answer: None,
                    answered_by: None,
                    answered_at: None,
                    created_at: now,
                    updated_at: now,
                };

                backend
                    .create_decision_card_and_question(&card, &pending_question)
                    .await?;

                Ok(WorkerAskQuestionResponse {
                    question_id,
                    decision_card_id: card_id,
                    ticket_id: ticket.id,
                    status: WorkerPendingQuestionStatus::Pending,
                    created_at: now,
                })
            }
            .await;

            if let Err(ref err) = result {
                tracing::warn!(
                    error = %err,
                    "detached Decision Inbox question escalation task failed"
                );
            }
            let _ = tx.send(result);
        });

        rx.await.map_err(|_| WorkerError::Internal)?
    }

    /// `POST /api/v1/worker/tasks/{ticket_id}/consultations`
    ///
    /// Rejected when a ticket/project stop, hold, or non-active project blocks work on this task.
    pub async fn consult_agent(
        &self,
        principal: &WorkerPrincipal,
        ticket_id: &TicketId,
        req: WorkerConsultAgentRequest,
    ) -> Result<WorkerConsultAgentResponse, WorkerError> {
        if principal.is_comms_room_scoped() {
            return Err(WorkerError::Forbidden(
                "comms room token cannot create ticket consultations",
            ));
        }
        let topic = validate_non_empty_bounded(&req.topic, MAX_TITLE_LEN, "topic is invalid")?;
        let prompt = validate_non_empty_bounded(&req.prompt, MAX_PROMPT_LEN, "prompt is invalid")?;

        let (ticket, _agent, active_execution) =
            self.authorize_ticket(principal, ticket_id).await?;
        let _ = self
            .ensure_not_stopped(&principal.org_id, &ticket, active_execution.as_ref())
            .await?;

        let roster = self.backend.load_org_roster(&principal.org_id).await?;
        let target = validate_consultation_target(
            &roster,
            &principal.org_id,
            &principal.agent_id,
            &req.target_agent_id,
            &req.required_actions,
        )?;

        let now = Utc::now();
        let card_id =
            DecisionCardId::new(generate_public_id("crd_", 12).map_err(|_| WorkerError::Internal)?)
                .map_err(|_| WorkerError::Internal)?;
        let consultation_id = generate_public_id("cns_", 12).map_err(|_| WorkerError::Internal)?;

        let card_title = truncate_str(
            &format!("Consultation [@{}]: {topic}", target.id()),
            MAX_TITLE_LEN,
        );
        let structured_prompt = format!(
            "Target agent: {} ({}, role: {})\nTopic: {}\nPrompt: {}",
            target.id(),
            target.name(),
            target.role(),
            topic,
            prompt
        );

        let card = DecisionCard::new(
            card_id.clone(),
            principal.org_id.clone(),
            ticket.product_id.clone(),
            card_title,
            DecisionCardKind::ClarificationQuestion {
                question: structured_prompt.clone(),
                options: Vec::new(),
            },
        )
        .map_err(|_| WorkerError::BadRequest("invalid consultation decision card"))?
        .with_context(
            Some(ticket.project_id.clone()),
            Some(ticket.id.clone()),
            Some(principal.agent_id.clone()),
        )
        .map_err(|_| WorkerError::Internal)?;

        let record = PendingQuestionRecord {
            id: consultation_id.clone(),
            org_id: principal.org_id.clone(),
            product_id: ticket.product_id.clone(),
            project_id: Some(ticket.project_id.clone()),
            ticket_id: Some(ticket.id.clone()),
            execution_id: active_execution
                .as_ref()
                .map(|snap| snap.record.execution_id().clone()),
            decision_card_id: Some(card_id.clone()),
            asked_by: Some(principal.agent_id.clone()),
            question: structured_prompt,
            options: Vec::new(),
            status: PendingQuestionStatus::Pending,
            answer: None,
            answered_by: None,
            answered_at: None,
            created_at: now,
            updated_at: now,
        };

        self.backend
            .create_decision_card_and_question(&card, &record)
            .await?;

        Ok(WorkerConsultAgentResponse {
            consultation_id,
            decision_card_id: card_id,
            ticket_id: ticket.id,
            requester_agent_id: principal.agent_id.clone(),
            target_agent_id: target.id().clone(),
            target_agent_name: target.name().to_string(),
            target_agent_role: target.role().to_string(),
            topic: topic.to_string(),
            status: WorkerPendingQuestionStatus::Pending,
            created_at: now,
        })
    }

    /// `POST /api/v1/worker/tasks/{ticket_id}/child-tickets`
    ///
    /// Enforces stop controls, monotonic scope attenuation, and full
    /// [`dispatch_core::OrgRoster::authorize_delegated_dispatch`] capability checks for non-self
    /// assignments.
    pub async fn create_child_ticket(
        &self,
        principal: &WorkerPrincipal,
        ticket_id: &TicketId,
        req: WorkerCreateChildTicketRequest,
    ) -> Result<WorkerCreateChildTicketResponse, WorkerError> {
        if principal.is_comms_room_scoped() {
            return Err(WorkerError::Forbidden(
                "comms room token cannot create child tickets",
            ));
        }
        let title = validate_non_empty_bounded(&req.title, MAX_TITLE_LEN, "title is invalid")?;
        if req.description.len() > MAX_DESCRIPTION_LEN
            || req
                .description
                .chars()
                .any(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t'))
        {
            return Err(WorkerError::BadRequest("description is invalid"));
        }

        let (parent_ticket, _agent, active_execution) =
            self.authorize_ticket(principal, ticket_id).await?;
        let product_policy = self
            .ensure_not_stopped(&principal.org_id, &parent_ticket, active_execution.as_ref())
            .await?;
        let project_scope = self
            .backend
            .get_project_scope(&principal.org_id, &parent_ticket.project_id)
            .await?;
        let parent_subtask_scope = self
            .backend
            .get_subtask_scope(&principal.org_id, &parent_ticket.id)
            .await?;

        let child_id =
            TicketId::new(generate_public_id("tkt_", 12).map_err(|_| WorkerError::Internal)?)
                .map_err(|_| WorkerError::Internal)?;

        let (effective_scope, parent_to_materialize, child_subtask_scope) = attenuate_child_scope(
            &parent_ticket,
            &child_id,
            req.scope,
            parent_subtask_scope.as_ref(),
            project_scope.as_ref(),
            product_policy.as_ref(),
        )?;

        if let Some(ref assignee_id) = req.assigned_agent_id {
            let roster = self.backend.load_org_roster(&principal.org_id).await?;
            if assignee_id == &principal.agent_id {
                let self_agent = roster
                    .agent(assignee_id)
                    .ok_or(WorkerError::DelegationRejected("assignee agent not found"))?;
                if self_agent.status() != AgentStatus::Active {
                    return Err(WorkerError::DelegationRejected(
                        "assignee agent is not active",
                    ));
                }
            } else {
                // Pass the child ticket's effective scoped actions into `authorize_delegated_dispatch`
                // so confused-deputy privilege escalation and missing assignee capabilities fail closed.
                let scoped_actions: Vec<ActionType> =
                    effective_scope.actions().iter().copied().collect();
                validate_consultation_target(
                    &roster,
                    &principal.org_id,
                    &principal.agent_id,
                    assignee_id,
                    &scoped_actions,
                )?;
            }
        }

        let now = Utc::now();
        let child_record = TicketRecord {
            id: child_id,
            org_id: principal.org_id.clone(),
            product_id: parent_ticket.product_id.clone(),
            project_id: parent_ticket.project_id.clone(),
            parent_ticket_id: Some(parent_ticket.id.clone()),
            assigned_agent_id: req.assigned_agent_id,
            linear_issue_id: None,
            title: title.to_string(),
            description: req.description,
            workflow: TicketWorkflow::new_with_kind(TicketStage::Backlog, req.kind)
                .map_err(|_| WorkerError::Internal)?,
            created_at: now,
            updated_at: now,
        };

        self.backend
            .create_child_ticket(
                &child_record,
                parent_to_materialize.as_ref(),
                child_subtask_scope.as_ref(),
            )
            .await?;

        Ok(WorkerCreateChildTicketResponse {
            ticket: WorkerTicketSummary::from(&child_record),
            effective_scope,
            subtask_scope: child_subtask_scope,
        })
    }

    /// `POST /api/v1/worker/tasks/{ticket_id}/artifacts`
    ///
    /// Intentionally permitted even when a stop/hold directive is active so workers can flush
    /// final redacted logs or partial evidence bundles prior to shutdown.
    pub async fn upload_artifact(
        &self,
        principal: &WorkerPrincipal,
        ticket_id: &TicketId,
        req: WorkerUploadArtifactRequest,
    ) -> Result<WorkerUploadArtifactResponse, WorkerError> {
        if principal.is_comms_room_scoped() {
            return Err(WorkerError::Forbidden(
                "comms room token cannot upload execution artifacts",
            ));
        }
        let store = self
            .artifacts
            .as_ref()
            .ok_or(WorkerError::StorageUnavailable)?;
        let (ticket, _agent, active_execution) =
            self.authorize_ticket(principal, ticket_id).await?;
        let execution_id =
            resolve_execution_id(req.execution_id.as_ref(), active_execution.as_ref())?;

        let content_type = req.content_type.trim().to_string();
        if content_type.is_empty() || content_type.chars().any(char::is_control) {
            return Err(WorkerError::BadRequest("content_type is invalid"));
        }
        let media_type = content_type
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        let is_binary_media = BINARY_MEDIA_TYPES.contains(&media_type.as_str());

        let max_bytes = store
            .max_artifact_bytes()
            .min(MAX_WORKER_ARTIFACT_BODY_BYTES);
        let payload = match req.encoding {
            WorkerArtifactEncoding::Utf8 => {
                if is_binary_media {
                    return Err(WorkerError::BadRequest(
                        "binary image artifacts must use base64 encoding",
                    ));
                }
                if req.body.len() > max_bytes {
                    return Err(WorkerError::PayloadTooLarge);
                }
                ArtifactPayload::text_bytes(req.body.into_bytes(), content_type)
            }
            WorkerArtifactEncoding::Base64 => {
                let max_encoded_len = max_bytes.saturating_mul(4).div_ceil(3).saturating_add(4);
                if req.body.len() > max_encoded_len {
                    return Err(WorkerError::PayloadTooLarge);
                }
                let decoded = BASE64_STANDARD
                    .decode(req.body.trim())
                    .map_err(|_| WorkerError::BadRequest("invalid base64 artifact payload"))?;
                if decoded.len() > max_bytes {
                    return Err(WorkerError::PayloadTooLarge);
                }
                if is_binary_media {
                    ArtifactPayload::binary(decoded, content_type)
                } else {
                    ArtifactPayload::text_bytes(decoded, content_type)
                }
            }
        };

        let mut metadata = Map::new();
        metadata.insert(
            "uploaded_by_agent_id".to_string(),
            Value::String(principal.agent_id.as_str().to_string()),
        );
        if let Some(raw_label) = req.label.as_deref() {
            let label = validate_non_empty_bounded(raw_label, MAX_LABEL_LEN, "label is invalid")?;
            metadata.insert("label".to_string(), Value::String(label.to_string()));
        }

        let scope = ArtifactScope {
            org_id: principal.org_id.clone(),
            product_id: ticket.product_id.clone(),
            project_id: Some(ticket.project_id.clone()),
            ticket_id: Some(ticket.id.clone()),
            execution_id,
        };
        let put_req = PutArtifactRequest::new(
            scope,
            req.category.to_artifact_kind(),
            req.file_name,
            payload,
        )
        .with_metadata(Value::Object(metadata));

        let stored = store
            .put_artifact(put_req)
            .await
            .map_err(map_storage_error)?;
        let reference = stored.to_artifact_reference().map_err(map_storage_error)?;
        if let Err(err) = self.backend.create_artifact_reference(&reference).await {
            let _ = store.delete_artifact(&stored.object_key).await;
            return Err(err);
        }

        let redacted_categories = stored
            .redacted_categories
            .iter()
            .filter_map(|cat| serde_json::to_value(cat).ok())
            .filter_map(|val| val.as_str().map(str::to_string))
            .collect();

        Ok(WorkerUploadArtifactResponse {
            artifact_id: stored.id,
            ticket_id: ticket.id,
            kind: stored.kind.as_str().to_string(),
            retention_class: stored.retention_class.into(),
            object_key: stored.object_key,
            content_type: stored.content_type,
            size_bytes: stored.size_bytes,
            sha256: stored.sha256,
            redaction_count: stored.redaction_count,
            redacted_categories,
            created_at: stored.created_at,
            expires_at: stored.expires_at,
        })
    }

    /// `POST /api/v1/worker/tasks/{ticket_id}/pull-requests`
    ///
    /// Enforces stop controls, agent `OpenPullRequest` permission, effective repository policy
    /// scope, strict ticket ownership of existing gates, and server-derived non-spoofable
    /// `worker:<agent_id>` author identity on gate creation.
    pub async fn report_pull_request(
        &self,
        principal: &WorkerPrincipal,
        ticket_id: &TicketId,
        req: WorkerReportPullRequestRequest,
    ) -> Result<WorkerReportPullRequestResponse, WorkerError> {
        if principal.is_comms_room_scoped() {
            return Err(WorkerError::Forbidden(
                "comms room token cannot report pull requests",
            ));
        }
        let base_branch = validate_branch_name(&req.base_branch)?;
        let pr_ref = PullRequestRef::new(req.repository.clone(), req.pr_number)
            .map_err(|_| WorkerError::BadRequest("pull request number must be positive"))?;
        let pr_url = validate_pr_url(&req.pr_url, pr_ref.repository(), pr_ref.number())?;

        let (ticket, agent, active_execution) = self.authorize_ticket(principal, ticket_id).await?;
        let product_policy = self
            .ensure_not_stopped(&principal.org_id, &ticket, active_execution.as_ref())
            .await?;

        if !agent
            .execution_permissions()
            .contains(&ActionType::OpenPullRequest)
        {
            return Err(WorkerError::Forbidden(
                "worker agent does not hold open_pull_request permission",
            ));
        }

        let project_scope = self
            .backend
            .get_project_scope(&principal.org_id, &ticket.project_id)
            .await?;
        let subtask_scope = self
            .backend
            .get_subtask_scope(&principal.org_id, &ticket.id)
            .await?;

        let effective_scope = resolve_effective_scope(
            subtask_scope.as_ref(),
            project_scope.as_ref(),
            product_policy.as_ref(),
        );
        effective_scope
            .authorizes(&ScopeCheck {
                action: ActionType::OpenPullRequest,
                repository: Some(req.repository.clone()),
                environment: None,
            })
            .map_err(|_| {
                WorkerError::ScopeViolation(
                    "repository or open_pull_request action is outside effective policy scope",
                )
            })?;

        let existing = self
            .backend
            .get_review_gate(&principal.org_id, &pr_ref)
            .await?;

        let (gate, created, head_advanced) = match existing {
            Some(stored) => {
                if stored.ticket_id.as_ref() != Some(&ticket.id) {
                    return Err(WorkerError::Conflict(REVIEW_GATE_CONFLICT_MSG));
                }
                let (updated, changed) = self
                    .backend
                    .advance_review_gate_head(
                        &principal.org_id,
                        &ticket.id,
                        &pr_ref,
                        req.head_sha.clone(),
                    )
                    .await?;
                (updated, false, changed)
            }
            None => {
                // Derive a non-GitHub-login server-side author identity (`worker:<agent_id>`) so
                // workers can never spoof a human reviewer's forge login to suppress reviews.
                let server_author = format!("worker:{}", principal.agent_id.as_str());
                let gate = ReviewGate::new(
                    pr_ref.clone(),
                    server_author,
                    req.head_sha.clone(),
                    ReviewPolicy::default(),
                )
                .map_err(|_| WorkerError::BadRequest("invalid pull request head SHA"))?;
                self.backend
                    .create_review_gate(&principal.org_id, &ticket.id, &gate)
                    .await?;
                (gate, true, false)
            }
        };

        let (gate_status, block_reasons, required_approvals, active_approvals) =
            summarize_review_gate(&gate);

        Ok(WorkerReportPullRequestResponse {
            ticket_id: ticket.id,
            repository: pr_ref.repository().clone(),
            pr_number: pr_ref.number(),
            pr_url,
            base_branch,
            head_sha: gate.head_sha().clone(),
            head_generation: gate.head_generation(),
            created,
            head_advanced,
            gate_status,
            block_reasons,
            required_approvals,
            active_approvals,
        })
    }

    async fn authorize_ticket(
        &self,
        principal: &WorkerPrincipal,
        ticket_id: &TicketId,
    ) -> Result<(TicketRecord, Agent, Option<ActiveExecutionSnapshot>), WorkerError> {
        let ticket = self
            .backend
            .get_ticket(&principal.org_id, ticket_id)
            .await?
            .ok_or(WorkerError::NotFound)?;

        let agent = self
            .backend
            .get_agent(&principal.org_id, &principal.agent_id)
            .await?
            .ok_or(WorkerError::Forbidden(
                "authenticated worker agent is not registered in organization",
            ))?;
        if agent.status() != AgentStatus::Active {
            return Err(WorkerError::Forbidden(
                "authenticated worker agent is not active",
            ));
        }

        let active_execution = self
            .backend
            .get_active_execution_for_ticket(&principal.org_id, &ticket.id)
            .await?;

        let authorized = match active_execution.as_ref() {
            Some(snap) => snap.record.agent_id() == &principal.agent_id,
            None => ticket.assigned_agent_id.as_ref() == Some(&principal.agent_id),
        };
        if !authorized {
            return Err(WorkerError::Forbidden(
                "worker token is not authorized for this ticket",
            ));
        }

        Ok((ticket, agent, active_execution))
    }

    async fn ensure_not_stopped(
        &self,
        org_id: &OrgId,
        ticket: &TicketRecord,
        active_execution: Option<&ActiveExecutionSnapshot>,
    ) -> Result<Option<ProductPolicy>, WorkerError> {
        let project = self
            .backend
            .get_project(org_id, &ticket.project_id)
            .await?
            .ok_or(WorkerError::NotFound)?;
        let product_policy = self
            .backend
            .get_product_policy(org_id, &ticket.product_id)
            .await?;
        let execution_guardrails = product_policy
            .as_ref()
            .map_or_else(ExecutionGuardrails::default, |p| p.execution_guardrails);
        let product_project_guardrails = product_policy
            .as_ref()
            .map_or_else(ProjectGuardrails::default, |p| p.project_guardrails);
        let project_guardrails = crate::owner::backend::effective_project_guardrails(
            self.backend
                .get_project_guardrails(org_id, &project.id)
                .await?,
            product_project_guardrails,
        );

        let directives = self
            .build_directives(
                org_id,
                ticket,
                &project,
                active_execution,
                execution_guardrails,
                project_guardrails,
            )
            .await?;
        if directives.should_stop {
            let reason = if !directives.stop_controls.is_empty() {
                "operation blocked while project or ticket stop control is active"
            } else if project.status != ProjectStatus::Active {
                "operation blocked because parent project is not active"
            } else if matches!(
                directives.project_guardrail_status,
                ProjectGuardrailStatus::Exceeded { .. }
            ) {
                "operation blocked because parent project guardrails are exceeded"
            } else if directives.hard_ceiling_reached {
                "operation blocked because execution hard ceiling has been reached"
            } else {
                "operation blocked while execution is cancelling or held"
            };
            return Err(WorkerError::TicketStopped(reason));
        }

        Ok(product_policy)
    }

    async fn collect_ticket_chain(
        &self,
        org_id: &OrgId,
        ticket: &TicketRecord,
    ) -> Result<Vec<TicketId>, WorkerError> {
        let mut chain = vec![ticket.id.clone()];
        let mut visited = BTreeSet::new();
        visited.insert(ticket.id.clone());

        let mut cursor = ticket.parent_ticket_id.clone();
        while let Some(parent_id) = cursor {
            if chain.len() >= MAX_TICKET_ANCESTRY_DEPTH || !visited.insert(parent_id.clone()) {
                return Err(WorkerError::Internal);
            }
            chain.push(parent_id.clone());
            cursor = self
                .backend
                .get_ticket(org_id, &parent_id)
                .await?
                .and_then(|t| t.parent_ticket_id);
        }
        Ok(chain)
    }

    async fn build_directives(
        &self,
        org_id: &OrgId,
        ticket: &TicketRecord,
        project: &ProjectRecord,
        active_execution: Option<&ActiveExecutionSnapshot>,
        execution_guardrails: ExecutionGuardrails,
        project_guardrails: ProjectGuardrails,
    ) -> Result<WorkerDirectives, WorkerError> {
        let controls = self.backend.list_stop_controls(org_id).await?;
        let chain = self.collect_ticket_chain(org_id, ticket).await?;
        let stop_controls = matching_stop_directives(&controls, &ticket.project_id, &chain);

        let mut stop_scope = stop_controls
            .iter()
            .find(|c| c.scope == StopScope::Project)
            .map(|_| StopScope::Project)
            .or_else(|| stop_controls.first().map(|c| c.scope));

        let mut hold_reason = None;
        let mut soft_checkpoint_reached = false;
        let mut hard_ceiling_reached = false;
        let mut run_stopping_or_held = false;

        if let Some(snap) = active_execution {
            if let Some(req_scope) = snap.record.stop_requested() {
                stop_scope = match (stop_scope, req_scope) {
                    (Some(StopScope::Project), _) | (_, StopScope::Project) => {
                        Some(StopScope::Project)
                    }
                    _ => Some(StopScope::Ticket),
                };
            }
            if let Some(reason) = snap.record.hold_reason() {
                hold_reason = Some(reason.to_string());
            }
            run_stopping_or_held = matches!(
                snap.record.outcome(),
                ExecutionOutcome::Cancelling | ExecutionOutcome::UnknownHold
            );

            let wall_elapsed = (Utc::now() - snap.started_at).num_seconds().max(0);
            let effective_elapsed = wall_elapsed.max(snap.reported_elapsed_secs.max(0));
            if let Ok(exec_status) = execution_guardrails.evaluate(0, effective_elapsed) {
                soft_checkpoint_reached = matches!(
                    exec_status,
                    ExecutionGuardrailStatus::SoftCheckpointReached
                        | ExecutionGuardrailStatus::HardCeilingReached
                );
                hard_ceiling_reached =
                    matches!(exec_status, ExecutionGuardrailStatus::HardCeilingReached);
            }
        }

        let project_guardrail_status = project_guardrails
            .evaluate(project.usage)
            .unwrap_or(ProjectGuardrailStatus::WithinAllowance);
        let project_halted = project.status != ProjectStatus::Active
            || matches!(
                project_guardrail_status,
                ProjectGuardrailStatus::Exceeded { .. }
            );
        if project_halted {
            stop_scope = Some(StopScope::Project);
        }

        let should_stop = !stop_controls.is_empty()
            || stop_scope.is_some()
            || hold_reason.is_some()
            || run_stopping_or_held
            || hard_ceiling_reached
            || project_halted;

        Ok(WorkerDirectives {
            should_stop,
            stop_scope,
            stop_controls,
            hold_reason,
            soft_checkpoint_reached,
            hard_ceiling_reached,
            project_guardrail_status,
        })
    }
}
