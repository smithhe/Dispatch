//! Global owner workspace search across tickets, projects, products, and agents.

use std::collections::HashMap;

use dispatch_core::{ProductId, RuntimeKind};

use crate::owner::OwnerError;
use crate::owner::types::{
    SearchAgentHit, SearchProductHit, SearchProjectHit, SearchTicketHit, WorkspaceSearchQuery,
    WorkspaceSearchResponse,
};

use super::core::OwnerService;
use super::helpers::{
    MAX_SEARCH_QUERY_LEN, contains_ci, ticket_matches_query, validate_non_empty_bounded,
};

const DEFAULT_SEARCH_LIMIT: usize = 20;
const MAX_SEARCH_LIMIT: usize = 50;

impl OwnerService {
    /// `GET /api/v1/search`
    pub async fn search_workspace(
        &self,
        query: WorkspaceSearchQuery,
    ) -> Result<WorkspaceSearchResponse, OwnerError> {
        let raw_q = query
            .q
            .as_deref()
            .ok_or(OwnerError::BadRequest("search query `q` is required"))?;
        let trimmed_q = validate_non_empty_bounded(
            raw_q,
            MAX_SEARCH_QUERY_LEN,
            "search query `q` must not be empty",
            "search query `q` exceeds maximum length",
        )?;

        let limit = match query.limit {
            Some(0) => return Err(OwnerError::BadRequest("limit must be between 1 and 50")),
            Some(n) if n > MAX_SEARCH_LIMIT => {
                return Err(OwnerError::BadRequest("limit must be between 1 and 50"));
            }
            Some(n) => n,
            None => DEFAULT_SEARCH_LIMIT,
        };

        let Some((org_id, _)) = self.resolve_org(query.org_id.as_deref()).await? else {
            return Ok(WorkspaceSearchResponse {
                org_id: None,
                query: trimmed_q,
                tickets: Vec::new(),
                projects: Vec::new(),
                products: Vec::new(),
                agents: Vec::new(),
            });
        };

        let needle = trimmed_q.to_ascii_lowercase();

        let product_records = self.backend.list_products_for_org(&org_id).await?;
        let product_policies = self.backend.list_product_policies_for_org(&org_id).await?;
        let policy_by_product: HashMap<&ProductId, &dispatch_core::ProductPolicy> =
            product_policies
                .iter()
                .map(|p| (&p.product_id, p))
                .collect();
        let product_name_by_id: HashMap<&ProductId, &str> = product_records
            .iter()
            .map(|p| (p.product.id(), p.product.name()))
            .collect();

        let tickets: Vec<SearchTicketHit> = self
            .backend
            .list_tickets_for_org(&org_id)
            .await?
            .into_iter()
            .filter(|t| ticket_matches_query(t, &needle))
            .take(limit)
            .map(|t| SearchTicketHit {
                product_name: product_name_by_id
                    .get(&t.product_id)
                    .map(|name| (*name).to_string()),
                id: t.id,
                product_id: t.product_id,
                project_id: t.project_id,
                title: t.title,
                stage: t.workflow.stage(),
                kind: t.workflow.kind(),
            })
            .collect();

        let projects: Vec<SearchProjectHit> = self
            .backend
            .list_projects_for_org(&org_id)
            .await?
            .into_iter()
            .filter(|g| {
                let prod_name_matches = product_name_by_id
                    .get(&g.product_id)
                    .is_some_and(|name| contains_ci(name, &needle));
                contains_ci(g.id.as_str(), &needle)
                    || contains_ci(&g.title, &needle)
                    || contains_ci(&g.description, &needle)
                    || contains_ci(g.product_id.as_str(), &needle)
                    || prod_name_matches
            })
            .take(limit)
            .map(|g| SearchProjectHit {
                product_name: product_name_by_id
                    .get(&g.product_id)
                    .map(|name| (*name).to_string()),
                id: g.id,
                product_id: g.product_id,
                title: g.title,
                status: g.status.into(),
            })
            .collect();

        let products: Vec<SearchProductHit> = product_records
            .iter()
            .filter(|rec| {
                let prod = &rec.product;
                let repos_match = policy_by_product.get(prod.id()).is_some_and(|p| {
                    p.scope
                        .repositories()
                        .iter()
                        .any(|r| contains_ci(r.as_str(), &needle))
                });
                contains_ci(prod.id().as_str(), &needle)
                    || contains_ci(prod.name(), &needle)
                    || contains_ci(prod.slug(), &needle)
                    || contains_ci(prod.description(), &needle)
                    || repos_match
            })
            .take(limit)
            .map(|rec| {
                let prod = &rec.product;
                SearchProductHit {
                    product_id: prod.id().clone(),
                    name: prod.name().to_string(),
                    slug: prod.slug().to_string(),
                    status: prod.status(),
                    allowed_repositories: policy_by_product
                        .get(prod.id())
                        .map(|p| {
                            p.scope
                                .repositories()
                                .iter()
                                .map(|r| r.as_str().to_string())
                                .collect()
                        })
                        .unwrap_or_default(),
                }
            })
            .collect();

        let agents: Vec<SearchAgentHit> = self
            .backend
            .list_agents_for_org(&org_id)
            .await?
            .into_iter()
            .filter(|a| {
                contains_ci(a.id().as_str(), &needle)
                    || contains_ci(a.name(), &needle)
                    || contains_ci(a.role(), &needle)
                    || contains_ci(runtime_label(a.runtime()), &needle)
            })
            .take(limit)
            .map(|a| SearchAgentHit {
                id: a.id().clone(),
                name: a.name().to_string(),
                role: a.role().to_string(),
                runtime: a.runtime(),
                status: a.status().into(),
            })
            .collect();

        Ok(WorkspaceSearchResponse {
            org_id: Some(org_id),
            query: trimmed_q,
            tickets,
            projects,
            products,
            agents,
        })
    }
}

const fn runtime_label(runtime: RuntimeKind) -> &'static str {
    match runtime {
        RuntimeKind::Codex => "codex",
        RuntimeKind::CursorCloud => "cursor_cloud cursor cloud",
        RuntimeKind::Antigravity => "antigravity",
    }
}
