//! Owner workspace Product CRUD and policy boundary management operations.

use std::collections::{BTreeSet, HashMap, HashSet};

use dispatch_core::{
    MAX_PRODUCT_DESCRIPTION_LEN, MAX_PRODUCT_NAME_LEN, PolicyScope, Product, ProductId,
    ProductPolicy, ProductStatus, RepoIdentifier, TicketStage, slugify_product_name,
    validate_product_slug,
};

use crate::db::ProjectStatus;

use super::super::OwnerError;
use super::super::backend::{ProductMutation, ProductPolicyMutation};
use super::super::service::{OwnerService, generate_random_hex_id};
use super::super::types::{
    CreateProductRequest, OwnerProductDetail, ProductListResponse, UpdateProductPolicyRequest,
    UpdateProductRequest,
};

impl OwnerService {
    /// `GET /api/v1/products`
    pub async fn list_products(
        &self,
        requested_org_id: Option<&str>,
    ) -> Result<ProductListResponse, OwnerError> {
        let Some((org_id, _)) = self.resolve_org(requested_org_id).await? else {
            return Ok(ProductListResponse {
                org_id: None,
                products: Vec::new(),
            });
        };

        let product_records = self.backend.list_products_for_org(&org_id).await?;
        let policies = self.backend.list_product_policies_for_org(&org_id).await?;
        let auto_merge_map = self.backend.list_product_auto_merge_repos(&org_id).await?;
        let projects = self.backend.list_projects_for_org(&org_id).await?;
        let tickets = self.backend.list_tickets_for_org(&org_id).await?;
        let routines = self.backend.list_routines_for_org(&org_id).await?;

        let policy_by_product: HashMap<&ProductId, &ProductPolicy> =
            policies.iter().map(|p| (&p.product_id, p)).collect();

        let mut project_counts: HashMap<&ProductId, (u64, u64)> = HashMap::new();
        for g in &projects {
            let entry = project_counts.entry(&g.product_id).or_default();
            entry.0 += 1;
            if g.status == ProjectStatus::Active {
                entry.1 += 1;
            }
        }
        let mut ticket_counts: HashMap<&ProductId, (u64, u64, u64, u64)> = HashMap::new();
        for t in &tickets {
            let entry = ticket_counts.entry(&t.product_id).or_default();
            entry.0 += 1;
            match t.workflow.stage() {
                TicketStage::InProgress => entry.1 += 1,
                TicketStage::Blocked => entry.2 += 1,
                TicketStage::Done => entry.3 += 1,
                TicketStage::Backlog | TicketStage::Ready | TicketStage::InReview => {}
            }
        }
        let mut routine_counts: HashMap<&ProductId, u64> = HashMap::new();
        for r in &routines {
            *routine_counts.entry(&r.product_id).or_default() += 1;
        }

        let products = product_records
            .iter()
            .map(|rec| {
                let prod = &rec.product;
                let policy = policy_by_product.get(prod.id()).copied();
                let allowed_repositories: Vec<String> = policy
                    .map(|p| {
                        p.scope
                            .repositories()
                            .iter()
                            .map(|r| r.as_str().to_string())
                            .collect()
                    })
                    .unwrap_or_default();
                let allowed_set: HashSet<&str> =
                    allowed_repositories.iter().map(String::as_str).collect();
                let mut auto_merge: Vec<String> = auto_merge_map
                    .get(prod.id())
                    .cloned()
                    .unwrap_or_default()
                    .into_iter()
                    .filter(|r| allowed_set.contains(r.as_str()))
                    .collect();
                auto_merge.sort();
                auto_merge.dedup();
                let (project_count, active_project_count) =
                    project_counts.get(prod.id()).copied().unwrap_or_default();
                let (ticket_count, in_progress_tickets, blocked_tickets, done_tickets) =
                    ticket_counts.get(prod.id()).copied().unwrap_or_default();
                OwnerProductDetail {
                    product_id: prod.id().clone(),
                    org_id: prod.org_id().clone(),
                    name: prod.name().to_string(),
                    slug: prod.slug().to_string(),
                    description: prod.description().to_string(),
                    status: prod.status(),
                    created_at: rec.created_at,
                    updated_at: rec.updated_at,
                    allowed_repositories,
                    auto_merge_repositories: auto_merge,
                    allowed_environments: policy
                        .map(|p| p.scope.environments().iter().cloned().collect())
                        .unwrap_or_default(),
                    allowed_actions: policy
                        .map(|p| p.scope.actions().iter().copied().collect())
                        .unwrap_or_default(),
                    execution_guardrails: policy
                        .map(|p| p.execution_guardrails)
                        .unwrap_or(self.config.execution_guardrails),
                    project_guardrails: policy
                        .map(|p| p.project_guardrails)
                        .unwrap_or(self.config.project_guardrails),
                    project_count,
                    active_project_count,
                    ticket_count,
                    in_progress_tickets,
                    blocked_tickets,
                    done_tickets,
                    routine_count: routine_counts.get(prod.id()).copied().unwrap_or(0),
                }
            })
            .collect();

        Ok(ProductListResponse {
            org_id: Some(org_id),
            products,
        })
    }

    /// `POST /api/v1/products`
    pub async fn create_product(
        &self,
        req: CreateProductRequest,
    ) -> Result<OwnerProductDetail, OwnerError> {
        let org_id = self.resolve_required_org(req.org_id.as_ref()).await?;

        let name = {
            let trimmed = req.name.trim();
            if trimmed.is_empty() {
                return Err(OwnerError::BadRequest("product name must not be empty"));
            }
            if trimmed.chars().count() > MAX_PRODUCT_NAME_LEN {
                return Err(OwnerError::BadRequest(
                    "product name exceeds maximum length",
                ));
            }
            trimmed.to_string()
        };
        let slug = match req.slug.as_deref() {
            Some(raw) => {
                let trimmed = raw.trim();
                validate_product_slug(trimmed).map_err(|_| {
                    OwnerError::BadRequest(
                        "product slug must be lowercase ASCII alphanumeric with optional single hyphens",
                    )
                })?;
                trimmed.to_string()
            }
            None => slugify_product_name(&name),
        };
        let description = match req.description {
            Some(raw) => {
                if raw.chars().count() > MAX_PRODUCT_DESCRIPTION_LEN {
                    return Err(OwnerError::BadRequest(
                        "product description exceeds maximum length",
                    ));
                }
                raw
            }
            None => String::new(),
        };
        let status = req.status.unwrap_or(ProductStatus::Active);

        let mut allowed_repos = BTreeSet::new();
        if let Some(raw_repos) = req.allowed_repositories {
            for raw in raw_repos {
                let parsed = RepoIdentifier::parse(raw.trim()).map_err(|_| {
                    OwnerError::BadRequest(
                        "allowed_repositories must use canonical `<owner>/<repo>` format",
                    )
                })?;
                allowed_repos.insert(parsed);
            }
        }

        let mut auto_merge_set = BTreeSet::new();
        if let Some(raw_auto_merge) = req.auto_merge_repositories {
            for raw in raw_auto_merge {
                let parsed = RepoIdentifier::parse(raw.trim()).map_err(|_| {
                    OwnerError::BadRequest(
                        "auto_merge_repositories must use canonical `<owner>/<repo>` format",
                    )
                })?;
                if !allowed_repos.contains(&parsed) {
                    return Err(OwnerError::BadRequest(
                        "auto_merge_repositories must be a subset of allowed_repositories",
                    ));
                }
                auto_merge_set.insert(parsed.as_str().to_string());
            }
        }
        let auto_merge_repos: Vec<String> = auto_merge_set.into_iter().collect();

        let allowed_envs = req.allowed_environments.unwrap_or_default();
        let allowed_actions = req.allowed_actions.unwrap_or_default();
        let scope = PolicyScope::new(allowed_repos, allowed_envs, allowed_actions)
            .map_err(|_| OwnerError::BadRequest("invalid product policy scope"))?;

        let execution_guardrails = req
            .execution_guardrails
            .unwrap_or(self.config.execution_guardrails);
        let project_guardrails = req
            .project_guardrails
            .unwrap_or(self.config.project_guardrails);

        let product_id =
            ProductId::new(generate_random_hex_id("prod_")?).map_err(|_| OwnerError::Internal)?;

        let product = Product::new(
            product_id.clone(),
            org_id.clone(),
            name,
            slug,
            description,
            status,
        )
        .map_err(|_| OwnerError::BadRequest("invalid product attributes"))?;

        let policy = ProductPolicy {
            org_id: org_id.clone(),
            product_id: product_id.clone(),
            scope,
            execution_guardrails,
            project_guardrails,
        };

        let record = self
            .backend
            .create_product_with_policy(&product, &policy, &auto_merge_repos)
            .await?;

        Ok(OwnerProductDetail {
            product_id: record.product.id().clone(),
            org_id: record.product.org_id().clone(),
            name: record.product.name().to_string(),
            slug: record.product.slug().to_string(),
            description: record.product.description().to_string(),
            status: record.product.status(),
            created_at: record.created_at,
            updated_at: record.updated_at,
            allowed_repositories: policy
                .scope
                .repositories()
                .iter()
                .map(|r| r.as_str().to_string())
                .collect(),
            auto_merge_repositories: auto_merge_repos,
            allowed_environments: policy.scope.environments().iter().cloned().collect(),
            allowed_actions: policy.scope.actions().iter().copied().collect(),
            execution_guardrails: policy.execution_guardrails,
            project_guardrails: policy.project_guardrails,
            project_count: 0,
            active_project_count: 0,
            ticket_count: 0,
            in_progress_tickets: 0,
            blocked_tickets: 0,
            done_tickets: 0,
            routine_count: 0,
        })
    }

    /// `PATCH /api/v1/products/{product_id}`
    pub async fn update_product(
        &self,
        requested_org_id: Option<&str>,
        product_id: &ProductId,
        req: UpdateProductRequest,
    ) -> Result<OwnerProductDetail, OwnerError> {
        let Some((org_id, _)) = self.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("product not found"));
        };

        let name = match req.name.as_deref() {
            Some(raw) => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    return Err(OwnerError::BadRequest("product name must not be empty"));
                }
                if trimmed.chars().count() > MAX_PRODUCT_NAME_LEN {
                    return Err(OwnerError::BadRequest(
                        "product name exceeds maximum length",
                    ));
                }
                Some(trimmed.to_string())
            }
            None => None,
        };
        let description = match req.description {
            Some(raw) => {
                if raw.chars().count() > MAX_PRODUCT_DESCRIPTION_LEN {
                    return Err(OwnerError::BadRequest(
                        "product description exceeds maximum length",
                    ));
                }
                Some(raw)
            }
            None => None,
        };

        let mutation = ProductMutation {
            name,
            description,
            status: req.status,
        };

        let Some(_) = self
            .backend
            .mutate_product(&org_id, product_id, &mutation)
            .await?
        else {
            return Err(OwnerError::NotFound("product not found in organization"));
        };

        let list = self.list_products(Some(org_id.as_str())).await?;
        list.products
            .into_iter()
            .find(|p| &p.product_id == product_id)
            .ok_or(OwnerError::NotFound("product not found"))
    }

    /// `PATCH /api/v1/products/{product_id}/policy`
    pub async fn update_product_policy(
        &self,
        requested_org_id: Option<&str>,
        product_id: &ProductId,
        req: UpdateProductPolicyRequest,
    ) -> Result<OwnerProductDetail, OwnerError> {
        let Some((org_id, _)) = self.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("product not found"));
        };

        let allowed_repositories = match req.allowed_repositories {
            Some(raw_list) => {
                let mut set = BTreeSet::new();
                for raw in raw_list {
                    let parsed = RepoIdentifier::parse(raw.trim()).map_err(|_| {
                        OwnerError::BadRequest(
                            "allowed_repositories must use canonical `<owner>/<repo>` format",
                        )
                    })?;
                    set.insert(parsed);
                }
                Some(set)
            }
            None => None,
        };

        let mutation = ProductPolicyMutation {
            allowed_repositories,
            allowed_environments: req.allowed_environments,
            allowed_actions: req.allowed_actions,
            auto_merge_repositories: req.auto_merge_repositories,
            execution_guardrails: req.execution_guardrails,
            project_guardrails: req.project_guardrails,
        };

        let Some(_) = self
            .backend
            .mutate_product_policy(&org_id, product_id, &mutation)
            .await?
        else {
            return Err(OwnerError::NotFound("product not found in organization"));
        };

        let list = self.list_products(Some(org_id.as_str())).await?;
        list.products
            .into_iter()
            .find(|p| &p.product_id == product_id)
            .ok_or(OwnerError::NotFound("product not found"))
    }
}
