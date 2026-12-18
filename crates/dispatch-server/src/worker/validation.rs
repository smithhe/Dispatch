//! Pure validation, scope-attenuation, roster delegation, and directive helpers for worker APIs.

use std::collections::BTreeSet;

use dispatch_core::{
    ActionType, Agent, AgentId, AgentStatus, ExecutionId, OrgId, OrgRoster, PolicyScope,
    ProductPolicy, ProjectId, ProjectScope, RepoIdentifier, ReviewGate, ReviewGateBlockReason,
    ReviewGateDecision, StopScope, SubtaskScope, TicketId,
};
use url::Url;

use crate::db::{PersistedStopControls, TicketRecord};
use crate::storage::StorageError;

use super::WorkerError;
use super::backend::ActiveExecutionSnapshot;
use super::types::{WorkerReviewGateStatus, WorkerStopDirective};

pub(crate) const MAX_NOTE_LEN: usize = 4_096;
pub(crate) const MAX_TITLE_LEN: usize = 256;
pub(crate) const MAX_DESCRIPTION_LEN: usize = 16_384;
pub(crate) const MAX_PROMPT_LEN: usize = 8_192;
pub(crate) const MAX_LABEL_LEN: usize = 256;
pub(crate) const MAX_BRANCH_LEN: usize = 256;
pub(crate) const MAX_PR_URL_LEN: usize = 2_048;
pub(crate) const MAX_IDEMPOTENCY_KEY_LEN: usize = 128;
pub(crate) const MAX_OPTIONS_COUNT: usize = 20;
pub(crate) const MAX_ELAPSED_DELTA_SECS: i64 = 86_400;
pub(crate) const MAX_TICKET_ANCESTRY_DEPTH: usize = 64;

pub(crate) const BINARY_MEDIA_TYPES: &[&str] =
    &["image/png", "image/jpeg", "image/webp", "image/gif"];

pub(crate) fn resolve_effective_scope(
    subtask_scope: Option<&SubtaskScope>,
    project_scope: Option<&ProjectScope>,
    product_policy: Option<&ProductPolicy>,
) -> PolicyScope {
    if let Some(sub) = subtask_scope {
        sub.scope().clone()
    } else if let Some(project) = project_scope {
        project.scope().clone()
    } else if let Some(product) = product_policy {
        product.scope.clone()
    } else {
        PolicyScope::default()
    }
}

pub(crate) fn attenuate_child_scope(
    parent_ticket: &TicketRecord,
    child_id: &TicketId,
    requested_scope: Option<PolicyScope>,
    parent_subtask_scope: Option<&SubtaskScope>,
    project_scope: Option<&ProjectScope>,
    product_policy: Option<&ProductPolicy>,
) -> Result<(PolicyScope, Option<SubtaskScope>, Option<SubtaskScope>), WorkerError> {
    if let Some(parent_sub) = parent_subtask_scope {
        let desired = requested_scope.unwrap_or_else(|| parent_sub.scope().clone());
        let child_sub = parent_sub
            .narrow_child(child_id.clone(), desired.clone())
            .map_err(|_| {
                WorkerError::ScopeViolation("child ticket scope widens beyond parent subtask scope")
            })?;
        return Ok((desired, None, Some(child_sub)));
    }

    if let Some(project) = project_scope {
        if let Some(product) = product_policy {
            project.validate_against_product(product).map_err(|_| {
                WorkerError::ScopeViolation("project scope is inconsistent with product policy")
            })?;
        }
        let had_requested_scope = requested_scope.is_some();
        let desired = requested_scope.unwrap_or_else(|| project.scope().clone());
        desired.validate_narrowing(project.scope()).map_err(|_| {
            WorkerError::ScopeViolation("child ticket scope widens beyond project scope")
        })?;

        // Materialize the parent's top-level SubtaskScope when absent so the FK chain in
        // `subtask_scopes` remains valid.
        if parent_ticket.parent_ticket_id.is_none() {
            let parent_sub =
                SubtaskScope::derive(parent_ticket.id.clone(), project, project.scope().clone())
                    .map_err(|_| {
                        WorkerError::ScopeViolation("failed to derive parent subtask scope")
                    })?;
            let child_sub = parent_sub
                .narrow_child(child_id.clone(), desired.clone())
                .map_err(|_| {
                    WorkerError::ScopeViolation("child ticket scope widens beyond parent scope")
                })?;
            return Ok((desired, Some(parent_sub), Some(child_sub)));
        }

        // Nested parent ticket lacks a persisted `subtask_scopes` row: fail closed if the caller
        // asked to narrow scope, because we cannot durably enforce the narrowed child scope
        // without the parent chain.
        if had_requested_scope && &desired != project.scope() {
            return Err(WorkerError::ScopeViolation(
                "cannot narrow child ticket scope because parent subtask lacks a persisted scope",
            ));
        }
        return Ok((project.scope().clone(), None, None));
    }

    if let Some(product) = product_policy {
        if let Some(ref requested) = requested_scope {
            requested.validate_narrowing(&product.scope).map_err(|_| {
                WorkerError::ScopeViolation("child ticket scope widens beyond product policy")
            })?;
            // Without a `project_scopes` row, `subtask_scopes` cannot be persisted; fail closed if
            // the caller requested a scope narrower than `product.scope` so narrowing is never
            // silently discarded.
            if requested != &product.scope {
                return Err(WorkerError::ScopeViolation(
                    "cannot persist narrowed child ticket scope without a project scope",
                ));
            }
        }
        return Ok((product.scope.clone(), None, None));
    }

    if requested_scope.is_some() {
        return Err(WorkerError::ScopeViolation(
            "cannot authorize child ticket scope without a parent policy ceiling",
        ));
    }

    Ok((PolicyScope::default(), None, None))
}

pub(crate) fn validate_consultation_target<'a>(
    roster: &'a OrgRoster,
    org_id: &OrgId,
    requester_id: &AgentId,
    target_id: &AgentId,
    required_actions: &[ActionType],
) -> Result<&'a Agent, WorkerError> {
    if requester_id == target_id {
        return Err(WorkerError::DelegationRejected(
            "agent cannot consult or delegate to itself",
        ));
    }

    let requester = roster
        .agent(requester_id)
        .filter(|a| a.org_id() == org_id)
        .ok_or(WorkerError::DelegationRejected(
            "requester agent is not in organization roster",
        ))?;
    let target = roster
        .agent(target_id)
        .filter(|a| a.org_id() == org_id)
        .ok_or(WorkerError::DelegationRejected(
            "target agent is not addressable in organization roster",
        ))?;

    if requester.status() != AgentStatus::Active {
        return Err(WorkerError::DelegationRejected(
            "requester agent is not active",
        ));
    }
    if target.status() != AgentStatus::Active {
        return Err(WorkerError::DelegationRejected(
            "target agent is disabled or paused",
        ));
    }

    if !required_actions.is_empty() {
        let actions: BTreeSet<ActionType> = required_actions.iter().copied().collect();
        roster
            .authorize_delegated_dispatch(requester_id, target_id, &BTreeSet::new(), &actions)
            .map_err(|_| {
                WorkerError::DelegationRejected(
                    "delegated consultation violates organization delegation or capability rules",
                )
            })?;
    } else {
        // Enforce OrgRoster delegation topology even for advisory consultations:
        // upward delegation is forbidden, and requester must be a manager of target or a
        // same-team peer sharing a concrete reporting manager.
        if roster
            .is_manager_of(target_id, requester_id)
            .map_err(|_| WorkerError::DelegationRejected("invalid reporting relationship"))?
        {
            return Err(WorkerError::DelegationRejected(
                "upward delegation to a reporting manager is forbidden",
            ));
        }
        let is_manager = roster
            .is_manager_of(requester_id, target_id)
            .map_err(|_| WorkerError::DelegationRejected("invalid reporting relationship"))?;
        let is_same_team_peer = requester.team_id() == target.team_id()
            && requester.reports_to().is_some()
            && requester.reports_to() == target.reports_to();
        if !is_manager && !is_same_team_peer {
            return Err(WorkerError::DelegationRejected(
                "target agent is outside requester's authorized delegation boundary",
            ));
        }
    }

    Ok(target)
}

pub(crate) fn matching_stop_directives(
    controls: &PersistedStopControls,
    project_id: &ProjectId,
    ticket_chain: &[TicketId],
) -> Vec<WorkerStopDirective> {
    let mut out = Vec::new();
    for (stopped_project, ctrl) in &controls.projects {
        if stopped_project == project_id {
            out.push(WorkerStopDirective {
                scope: StopScope::Project,
                target_id: stopped_project.as_str().to_string(),
                reason: ctrl.reason().to_string(),
            });
        }
    }
    for (stopped_ticket, ctrl) in &controls.tickets {
        if ticket_chain.contains(stopped_ticket) {
            out.push(WorkerStopDirective {
                scope: StopScope::Ticket,
                target_id: stopped_ticket.as_str().to_string(),
                reason: ctrl.reason().to_string(),
            });
        }
    }
    out
}

pub(crate) fn resolve_execution_id(
    requested: Option<&ExecutionId>,
    active: Option<&ActiveExecutionSnapshot>,
) -> Result<Option<ExecutionId>, WorkerError> {
    match (requested, active) {
        (Some(req_id), Some(snap)) if snap.record.execution_id() == req_id => {
            Ok(Some(req_id.clone()))
        }
        (Some(_), _) => Err(WorkerError::BadRequest(
            "execution_id does not match an active execution run on this ticket",
        )),
        (None, Some(snap)) => Ok(Some(snap.record.execution_id().clone())),
        (None, None) => Ok(None),
    }
}

pub(crate) fn map_storage_error(err: StorageError) -> WorkerError {
    match err {
        StorageError::PayloadTooLarge { .. } => WorkerError::PayloadTooLarge,
        StorageError::UnsupportedContentType { .. } | StorageError::BinaryNotAllowedForLogs => {
            WorkerError::UnsupportedMediaType
        }
        StorageError::InvalidObjectKey(_)
        | StorageError::InvalidScope(_)
        | StorageError::BinarySignatureMismatch { .. }
        | StorageError::Redaction(_) => {
            WorkerError::BadRequest("artifact failed validation or redaction checks")
        }
        StorageError::InvalidConfig(_)
        | StorageError::NotFound { .. }
        | StorageError::IntegrityMismatch { .. }
        | StorageError::IdGeneration
        | StorageError::Backend(_) => WorkerError::Internal,
    }
}

pub(crate) fn summarize_review_gate(
    gate: &ReviewGate,
) -> (WorkerReviewGateStatus, Vec<String>, i32, usize) {
    let required_approvals = gate.policy().required_approvals();
    let active_approvals = gate.active_approvers_for_head().len();
    match gate.evaluate() {
        ReviewGateDecision::Unlocked { .. } => (
            WorkerReviewGateStatus::ReadyToMerge,
            Vec::new(),
            required_approvals,
            active_approvals,
        ),
        ReviewGateDecision::Locked { reasons, .. } => {
            let formatted = reasons
                .into_iter()
                .map(|reason| match reason {
                    ReviewGateBlockReason::InsufficientApprovals { current, required } => {
                        format!("insufficient_approvals ({current}/{required})")
                    }
                    ReviewGateBlockReason::ChangesRequested { reviewers } => {
                        format!("changes_requested ({})", reviewers.join(", "))
                    }
                    ReviewGateBlockReason::StaleApprovalsOnly { stale_count } => {
                        format!("stale_approvals_only ({stale_count})")
                    }
                })
                .collect();
            (
                WorkerReviewGateStatus::Blocked,
                formatted,
                required_approvals,
                active_approvals,
            )
        }
    }
}

pub(crate) fn validate_non_empty_bounded<'a>(
    raw: &'a str,
    max_len: usize,
    err_msg: &'static str,
) -> Result<&'a str, WorkerError> {
    if raw
        .chars()
        .any(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t'))
    {
        return Err(WorkerError::BadRequest(err_msg));
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > max_len {
        return Err(WorkerError::BadRequest(err_msg));
    }
    Ok(trimmed)
}

pub(crate) fn validate_idempotency_key(raw: &str) -> Result<String, WorkerError> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.len() > MAX_IDEMPOTENCY_KEY_LEN
        || trimmed.chars().any(|c| c.is_control() || c.is_whitespace())
    {
        return Err(WorkerError::BadRequest(
            "idempotency_key must be 1..=128 non-whitespace printable characters",
        ));
    }
    Ok(trimmed.to_string())
}

pub(crate) fn validate_branch_name(raw: &str) -> Result<String, WorkerError> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.len() > MAX_BRANCH_LEN
        || trimmed.contains("..")
        || trimmed.starts_with('/')
        || trimmed.ends_with('/')
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_graphic() && !matches!(b, b'\\' | b'~' | b'^' | b':' | b'?' | b'*'))
    {
        return Err(WorkerError::BadRequest("base_branch is invalid"));
    }
    Ok(trimmed.to_string())
}

/// Validates and canonicalizes a pull request URL against the declared repository and PR number.
///
/// Enforces `https`, rejects embedded credentials, query parameters, and fragments, strips
/// trailing slashes, and verifies the path matches `<owner>/<repo>/(pull|pulls|-/merge_requests)/<n>`.
///
/// Trust boundary: any syntactically valid HTTPS forge host (cloud or self-hosted) is accepted
/// because `ProductPolicy` does not yet model an explicit forge host allowlist, and `pr_url` is
/// echoed in the worker response rather than persisted to `review_gates`.
pub(crate) fn validate_pr_url(
    raw: &str,
    repository: &RepoIdentifier,
    pr_number: i64,
) -> Result<String, WorkerError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_PR_URL_LEN || trimmed.chars().any(char::is_control)
    {
        return Err(WorkerError::BadRequest("pr_url is invalid"));
    }
    let mut parsed =
        Url::parse(trimmed).map_err(|_| WorkerError::BadRequest("pr_url is invalid"))?;
    if parsed.scheme() != "https"
        || parsed.host_str().is_none()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return Err(WorkerError::BadRequest(
            "pr_url must be a canonical https URL without credentials, query parameters, or fragments",
        ));
    }

    let trimmed_path = parsed.path().trim_end_matches('/').to_string();
    let path = trimmed_path.to_ascii_lowercase();
    let repo_prefix = format!("/{}", repository.as_str());
    let expected_suffixes = [
        format!("{repo_prefix}/pull/{pr_number}"),
        format!("{repo_prefix}/pulls/{pr_number}"),
        format!("{repo_prefix}/-/merge_requests/{pr_number}"),
    ];
    if !expected_suffixes.contains(&path) {
        return Err(WorkerError::BadRequest(
            "pr_url path must match the declared repository and pull request number",
        ));
    }
    parsed.set_path(&trimmed_path);

    Ok(parsed.to_string())
}

pub(crate) fn default_question_title(question: &str) -> String {
    let first_line = question.lines().next().unwrap_or(question).trim();
    truncate_str(first_line, 120)
}

pub(crate) fn truncate_str(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].to_string()
}
