//! Interactive Agent Chat session enrichment, message formatting, and telemetry folding.

use std::collections::HashMap;

use dispatch_core::{
    AgentId, ChatAutonomyMode, OrgId, ProductId, ProductPolicy, RepoIdentifier, RuntimeKind,
    compute_effective_chat_autonomy,
};

use super::super::OwnerError;
use super::super::backend::{AgentChatMessageRecord, AgentChatSessionRecord};
use super::super::service::OwnerService;
use super::super::types::{
    AgentChatMessageItem, AgentChatSessionSummary, ChatContextUsage, ChatSubAgentItem,
    ChatSubAgentStatus, OwnerAgentStatus,
};

impl OwnerService {
    pub(in crate::owner) async fn format_chat_session(
        &self,
        org_id: &OrgId,
        rec: &AgentChatSessionRecord,
    ) -> Result<AgentChatSessionSummary, OwnerError> {
        let enrichment = self.load_chat_enrichment(org_id).await?;
        Ok(enrichment.format_session(rec))
    }

    pub(super) async fn load_chat_enrichment(
        &self,
        org_id: &OrgId,
    ) -> Result<ChatEnrichmentContext, OwnerError> {
        let agents = self.backend.list_agents_for_org(org_id).await?;
        let agent_metadata = self.backend.list_agent_metadata_for_org(org_id).await?;
        let products = self.backend.list_products_for_org(org_id).await?;
        let policies = self.backend.list_product_policies_for_org(org_id).await?;
        let auto_merge = self.backend.list_product_auto_merge_repos(org_id).await?;

        let agent_by_id: HashMap<AgentId, dispatch_core::Agent> =
            agents.into_iter().map(|a| (a.id().clone(), a)).collect();
        let product_name_by_id: HashMap<ProductId, String> = products
            .into_iter()
            .map(|p| (p.product.id().clone(), p.product.name().to_string()))
            .collect();
        let policy_by_product: HashMap<ProductId, ProductPolicy> = policies
            .into_iter()
            .map(|p| (p.product_id.clone(), p))
            .collect();

        Ok(ChatEnrichmentContext {
            agent_by_id,
            agent_metadata,
            product_name_by_id,
            policy_by_product,
            auto_merge_by_product: auto_merge,
        })
    }
}

pub(super) struct ChatEnrichmentContext {
    agent_by_id: HashMap<AgentId, dispatch_core::Agent>,
    agent_metadata: HashMap<AgentId, super::super::backend::AgentMetadata>,
    product_name_by_id: HashMap<ProductId, String>,
    policy_by_product: HashMap<ProductId, ProductPolicy>,
    auto_merge_by_product: HashMap<ProductId, Vec<String>>,
}

impl ChatEnrichmentContext {
    pub(super) fn format_session(&self, rec: &AgentChatSessionRecord) -> AgentChatSessionSummary {
        let agent = self.agent_by_id.get(&rec.agent_id);
        let agent_name = agent
            .map(|a| a.name().to_string())
            .unwrap_or_else(|| rec.agent_id.as_str().to_string());
        let agent_role = agent
            .map(|a| a.role().to_string())
            .unwrap_or_else(|| "agent".to_string());
        let agent_runtime_kind = agent.map(|a| a.runtime()).unwrap_or(RuntimeKind::Codex);
        let agent_status = agent
            .map(|a| OwnerAgentStatus::from(a.status()))
            .unwrap_or(OwnerAgentStatus::Disabled);
        let agent_chat_autonomy_mode = agent
            .map(|a| a.chat_autonomy_mode())
            .unwrap_or(ChatAutonomyMode::PlanReadOnly);
        let policy = rec
            .product_id
            .as_ref()
            .and_then(|pid| self.policy_by_product.get(pid));
        let auto_merge = rec
            .product_id
            .as_ref()
            .and_then(|pid| self.auto_merge_by_product.get(pid))
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let parsed_repo = rec
            .repository
            .as_deref()
            .and_then(|r| RepoIdentifier::parse(r).ok());
        let effective = compute_effective_chat_autonomy(
            agent_chat_autonomy_mode,
            rec.autonomy_override
                .map(|ov| dispatch_core::clamp_autonomy_for_runtime(agent_runtime_kind, ov)),
            policy,
            auto_merge,
            parsed_repo.as_ref(),
        );
        let effective_mode =
            dispatch_core::clamp_autonomy_for_runtime(agent_runtime_kind, effective.effective_mode);
        let agent_model = self
            .agent_metadata
            .get(&rec.agent_id)
            .and_then(|m| m.model.clone());
        let product_name = rec
            .product_id
            .as_ref()
            .and_then(|pid| self.product_name_by_id.get(pid).cloned());

        // Elide any stale override that now exceeds the agent's lowered hire-time ceiling,
        // and defensively clamp runtime-unsupported overrides.
        let visible_override = rec
            .autonomy_override
            .map(|ov| dispatch_core::clamp_autonomy_for_runtime(agent_runtime_kind, ov))
            .filter(|ov| agent_chat_autonomy_mode.allows_step_down_to(*ov));
        let unread_count = (rec.latest_event_seq - rec.last_read_seq).max(0) as u64;

        AgentChatSessionSummary {
            id: rec.id.clone(),
            org_id: rec.org_id.clone(),
            agent_id: rec.agent_id.clone(),
            agent_name,
            agent_role,
            agent_runtime_kind,
            agent_status,
            agent_chat_autonomy_mode,
            autonomy_override: visible_override,
            effective_autonomy_mode: effective_mode,
            agent_model,
            scope_kind: rec.scope_kind,
            product_id: rec.product_id.clone(),
            product_name,
            project_id: rec.project_id.clone(),
            ticket_id: rec.ticket_id.clone(),
            title: rec.title.clone(),
            pinned: rec.pinned,
            status: rec.status,
            snoozed_until: rec.snoozed_until,
            last_read_seq: rec.last_read_seq,
            latest_event_seq: rec.latest_event_seq,
            unread_count,
            needs_attention: rec.needs_attention,
            pending_approval_count: rec.pending_approval_count,
            pending_question_count: rec.pending_question_count,
            repository: rec.repository.clone(),
            base_ref: rec.base_ref.clone(),
            worktree_active: rec.worktree_path.is_some(),
            message_count: rec.message_count,
            last_message_preview: rec.last_message_preview.clone(),
            created_at: rec.created_at,
            updated_at: rec.updated_at,
            last_message_at: rec.last_message_at,
        }
    }
}

/// Folds event-sourced context window telemetry and sub-agent status entries from
/// persisted `agent_chat_events` without requiring additional database tables.
pub(crate) fn fold_chat_session_telemetry(
    events: &[super::super::backend::AgentChatEventRecord],
) -> (Option<ChatContextUsage>, Vec<ChatSubAgentItem>) {
    let mut context_usage: Option<ChatContextUsage> = None;
    let mut sub_agent_order: Vec<String> = Vec::new();
    let mut sub_agents_by_id: std::collections::HashMap<String, ChatSubAgentItem> =
        std::collections::HashMap::new();

    for ev in events {
        match ev.event_type.as_str() {
            "context_usage_updated" => {
                let used = ev
                    .payload_json
                    .get("used_tokens")
                    .and_then(serde_json::Value::as_u64);
                let max = ev
                    .payload_json
                    .get("max_tokens")
                    .and_then(serde_json::Value::as_u64)
                    .filter(|v| *v > 0);
                if let (Some(used_tokens), Some(max_tokens)) = (used, max) {
                    let percent_used =
                        ((used_tokens as f64 / max_tokens as f64) * 100.0).clamp(0.0, 100.0) as f32;
                    let compacted_at = context_usage.as_ref().and_then(|u| u.compacted_at);
                    context_usage = Some(ChatContextUsage {
                        used_tokens,
                        max_tokens,
                        percent_used,
                        compacted_at,
                    });
                }
            }
            "context_compacted" => {
                let used_tokens = ev
                    .payload_json
                    .get("used_tokens")
                    .and_then(serde_json::Value::as_u64)
                    .unwrap_or(0);
                let max_tokens = ev
                    .payload_json
                    .get("max_tokens")
                    .and_then(serde_json::Value::as_u64)
                    .filter(|v| *v > 0)
                    .unwrap_or(200_000);
                let percent_used =
                    ((used_tokens as f64 / max_tokens as f64) * 100.0).clamp(0.0, 100.0) as f32;
                let compacted_at = ev
                    .payload_json
                    .get("compacted_at")
                    .and_then(serde_json::Value::as_str)
                    .and_then(|s| s.parse::<chrono::DateTime<chrono::Utc>>().ok())
                    .unwrap_or(ev.created_at);
                context_usage = Some(ChatContextUsage {
                    used_tokens,
                    max_tokens,
                    percent_used,
                    compacted_at: Some(compacted_at),
                });
            }
            "sub_agent_updated" => {
                let Some(id) = ev
                    .payload_json
                    .get("sub_agent_id")
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                else {
                    continue;
                };
                let role = ev
                    .payload_json
                    .get("role")
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("Sub-agent")
                    .to_string();
                let status = match ev
                    .payload_json
                    .get("status")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("running")
                {
                    "completed" => ChatSubAgentStatus::Completed,
                    "failed" => ChatSubAgentStatus::Failed,
                    _ => ChatSubAgentStatus::Running,
                };
                let summary = ev
                    .payload_json
                    .get("summary")
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string);
                let is_terminal = !matches!(status, ChatSubAgentStatus::Running);

                if let Some(existing) = sub_agents_by_id.get_mut(id) {
                    existing.role = role;
                    existing.status = status;
                    if summary.is_some() {
                        existing.summary = summary;
                    }
                    if is_terminal {
                        existing.completed_at = Some(ev.created_at);
                    }
                } else {
                    sub_agent_order.push(id.to_string());
                    sub_agents_by_id.insert(
                        id.to_string(),
                        ChatSubAgentItem {
                            id: id.to_string(),
                            role,
                            status,
                            summary,
                            started_at: ev.created_at,
                            completed_at: is_terminal.then_some(ev.created_at),
                        },
                    );
                }
            }
            _ => {}
        }
    }

    let sub_agents = sub_agent_order
        .into_iter()
        .filter_map(|id| sub_agents_by_id.remove(&id))
        .collect();
    (context_usage, sub_agents)
}

pub(super) fn format_chat_message(rec: AgentChatMessageRecord) -> AgentChatMessageItem {
    AgentChatMessageItem {
        id: rec.id,
        session_id: rec.session_id,
        seq: rec.seq,
        role: rec.role,
        content: rec.content,
        model: rec.model,
        status: rec.status,
        created_at: rec.created_at,
    }
}
