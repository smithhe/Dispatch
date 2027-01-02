//! Saved workspace board view listing, creation, validation, and deletion.

use chrono::Utc;

use crate::db::SavedViewRecord;
use crate::owner::OwnerError;
use crate::owner::types::{
    CreateSavedViewRequest, DeleteSavedViewResponse, SavedViewItem, SavedViewListResponse,
};

use super::core::OwnerService;
use super::helpers::{MAX_SEARCH_QUERY_LEN, generate_random_hex_id, validate_non_empty_bounded};

const MAX_SAVED_VIEW_NAME_LEN: usize = 120;
const MAX_SAVED_VIEW_ID_LEN: usize = 128;

impl OwnerService {
    /// `GET /api/v1/saved-views`
    pub async fn list_saved_views(
        &self,
        requested_org_id: Option<&str>,
    ) -> Result<SavedViewListResponse, OwnerError> {
        let Some((org_id, _)) = self.resolve_org(requested_org_id).await? else {
            return Ok(SavedViewListResponse {
                org_id: None,
                views: Vec::new(),
            });
        };

        let views = self
            .backend
            .list_saved_views_for_org(&org_id)
            .await?
            .into_iter()
            .map(saved_view_to_item)
            .collect();

        Ok(SavedViewListResponse {
            org_id: Some(org_id),
            views,
        })
    }

    /// `POST /api/v1/saved-views`
    pub async fn create_saved_view(
        &self,
        req: CreateSavedViewRequest,
    ) -> Result<SavedViewItem, OwnerError> {
        let org_id = self.resolve_required_org(req.org_id.as_ref()).await?;
        let name = validate_non_empty_bounded(
            &req.name,
            MAX_SAVED_VIEW_NAME_LEN,
            "saved view name must not be empty",
            "saved view name exceeds maximum length",
        )?;

        let mut filters = req.filters;
        if let Some(ref q) = filters.q {
            let trimmed = q.trim();
            if trimmed.len() > MAX_SEARCH_QUERY_LEN {
                return Err(OwnerError::BadRequest(
                    "saved view search query exceeds maximum length",
                ));
            }
            filters.q = if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            };
        }

        let now = Utc::now();
        let record = SavedViewRecord {
            id: generate_saved_view_id()?,
            org_id,
            name,
            layout: req.layout,
            filters,
            created_at: now,
            updated_at: now,
        };
        self.backend.create_saved_view(&record).await?;
        Ok(saved_view_to_item(record))
    }

    /// `DELETE /api/v1/saved-views/{view_id}`
    pub async fn delete_saved_view(
        &self,
        requested_org_id: Option<&str>,
        view_id: &str,
    ) -> Result<DeleteSavedViewResponse, OwnerError> {
        validate_saved_view_id(view_id)?;
        let Some((org_id, _)) = self.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("saved view not found"));
        };
        let deleted = self.backend.delete_saved_view(&org_id, view_id).await?;
        if !deleted {
            return Err(OwnerError::NotFound("saved view not found"));
        }
        Ok(DeleteSavedViewResponse {
            view_id: view_id.to_string(),
            deleted: true,
        })
    }
}

fn saved_view_to_item(record: SavedViewRecord) -> SavedViewItem {
    SavedViewItem {
        id: record.id,
        org_id: record.org_id,
        name: record.name,
        layout: record.layout,
        filters: record.filters,
        created_at: record.created_at,
        updated_at: record.updated_at,
    }
}

fn validate_saved_view_id(raw: &str) -> Result<(), OwnerError> {
    if raw.is_empty()
        || raw.len() > MAX_SAVED_VIEW_ID_LEN
        || !raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    {
        return Err(OwnerError::BadRequest("invalid saved view identifier"));
    }
    Ok(())
}

fn generate_saved_view_id() -> Result<String, OwnerError> {
    generate_random_hex_id("view_")
}
