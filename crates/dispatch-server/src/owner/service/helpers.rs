//! Shared input validation, optional ID parsing, query matching, stage counting, and ID helpers.

use dispatch_core::{AgentId, ProductId, ProjectId, TicketStage};
use rand::TryRngCore as _;
use rand::rngs::OsRng;

use crate::db::TicketRecord;
use crate::owner::OwnerError;
use crate::owner::types::StageCount;

pub(super) const MAX_SEARCH_QUERY_LEN: usize = 256;

pub(super) fn empty_stage_counts() -> Vec<StageCount> {
    TicketStage::ALL
        .into_iter()
        .map(|stage| StageCount { stage, count: 0 })
        .collect()
}

pub(in crate::owner) fn validate_non_empty_bounded(
    raw: &str,
    max_len: usize,
    empty_msg: &'static str,
    too_long_msg: &'static str,
) -> Result<String, OwnerError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(OwnerError::BadRequest(empty_msg));
    }
    if trimmed.len() > max_len {
        return Err(OwnerError::BadRequest(too_long_msg));
    }
    Ok(trimmed.to_string())
}

pub(in crate::owner) fn parse_optional_product_id(
    raw: Option<&str>,
) -> Result<Option<ProductId>, OwnerError> {
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        Some(s) => ProductId::new(s)
            .map(Some)
            .map_err(|_| OwnerError::BadRequest("invalid product_id filter")),
        None => Ok(None),
    }
}

pub(in crate::owner) fn parse_optional_project_id(
    raw: Option<&str>,
) -> Result<Option<ProjectId>, OwnerError> {
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        Some(s) => ProjectId::new(s)
            .map(Some)
            .map_err(|_| OwnerError::BadRequest("invalid project_id filter")),
        None => Ok(None),
    }
}

pub(super) fn parse_optional_agent_id(raw: Option<&str>) -> Result<Option<AgentId>, OwnerError> {
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        Some(s) => AgentId::new(s)
            .map(Some)
            .map_err(|_| OwnerError::BadRequest("invalid agent_id filter")),
        None => Ok(None),
    }
}

pub(super) fn normalize_optional_search_filter(
    raw: Option<&str>,
) -> Result<Option<String>, OwnerError> {
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        Some(s) if s.len() > MAX_SEARCH_QUERY_LEN => Err(OwnerError::BadRequest(
            "search query exceeds maximum length",
        )),
        Some(s) => Ok(Some(s.to_ascii_lowercase())),
        None => Ok(None),
    }
}

pub(super) fn contains_ci(haystack: &str, needle_lower: &str) -> bool {
    haystack.to_ascii_lowercase().contains(needle_lower)
}

pub(super) fn ticket_matches_query(ticket: &TicketRecord, needle_lower: &str) -> bool {
    contains_ci(ticket.id.as_str(), needle_lower)
        || contains_ci(&ticket.title, needle_lower)
        || contains_ci(&ticket.description, needle_lower)
        || contains_ci(ticket.product_id.as_str(), needle_lower)
        || contains_ci(ticket.project_id.as_str(), needle_lower)
        || ticket
            .linear_issue_id
            .as_deref()
            .is_some_and(|id| contains_ci(id, needle_lower))
        || ticket.workflow.blocker().is_some_and(|b| {
            contains_ci(&b.reason, needle_lower)
                || contains_ci(&b.owner, needle_lower)
                || contains_ci(&b.next_action, needle_lower)
        })
}

pub(in crate::owner) fn generate_random_hex_id(prefix: &str) -> Result<String, OwnerError> {
    let mut bytes = [0u8; 8];
    OsRng
        .try_fill_bytes(&mut bytes)
        .map_err(|_| OwnerError::Internal)?;
    let mut out = String::with_capacity(prefix.len() + 16);
    out.push_str(prefix);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02x}");
    }
    Ok(out)
}
