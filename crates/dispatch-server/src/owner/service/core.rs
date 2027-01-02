//! Core [`OwnerService`] state, constructors, accessors, and organization resolution.

use std::collections::HashSet;
use std::sync::{Arc, Mutex as StdMutex};

use dispatch_core::{ChatSessionId, OrgId, ServerConfig};

use crate::owner::OwnerError;
use crate::owner::backend::OwnerBackend;
use crate::runtime::ExecutionSupervisor;

/// Coordinates authenticated owner workspace operations over an [`OwnerBackend`].
#[derive(Clone)]
pub struct OwnerService {
    pub(in crate::owner) backend: Arc<dyn OwnerBackend>,
    pub(in crate::owner) config: Arc<ServerConfig>,
    pub(in crate::owner) supervisor: Option<Arc<ExecutionSupervisor>>,
    pub(in crate::owner) in_flight_chat_turns: Arc<StdMutex<HashSet<(OrgId, ChatSessionId)>>>,
}

impl OwnerService {
    pub fn new(backend: Arc<dyn OwnerBackend>, config: Arc<ServerConfig>) -> Self {
        Self {
            backend,
            config,
            supervisor: None,
            in_flight_chat_turns: Arc::new(StdMutex::new(HashSet::new())),
        }
    }

    /// Attaches an [`ExecutionSupervisor`] so owner unknown-outcome hold reconciliations also
    /// release live in-memory supervisor locks and adapter slots.
    pub fn with_execution_supervisor(mut self, supervisor: Arc<ExecutionSupervisor>) -> Self {
        self.supervisor = Some(supervisor);
        self
    }

    /// Replaces the backing [`OwnerBackend`] while preserving server config and any attached
    /// [`ExecutionSupervisor`].
    pub(crate) fn with_backend(mut self, backend: Arc<dyn OwnerBackend>) -> Self {
        self.backend = backend;
        self
    }

    /// Returns any attached [`ExecutionSupervisor`].
    pub fn execution_supervisor(&self) -> Option<&Arc<ExecutionSupervisor>> {
        self.supervisor.as_ref()
    }

    pub fn backend(&self) -> &Arc<dyn OwnerBackend> {
        &self.backend
    }

    pub fn public_url(&self) -> &str {
        &self.config.public_url
    }

    /// Resolves the target organization for an owner request.
    ///
    /// When `requested` is `Some`, validates its format and verifies the organization exists
    /// (failing closed with `404` when absent). When `None`, deterministically selects the first
    /// organization by sorted ID, or `Ok(None)` when the workspace has no organizations yet.
    pub(crate) async fn resolve_org(
        &self,
        requested: Option<&str>,
    ) -> Result<Option<(OrgId, String)>, OwnerError> {
        if let Some(raw) = requested {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Err(OwnerError::BadRequest("org_id must not be empty"));
            }
            let org_id = OrgId::new(trimmed)
                .map_err(|_| OwnerError::BadRequest("invalid org_id identifier"))?;
            let org = self
                .backend
                .get_organization(&org_id)
                .await?
                .ok_or(OwnerError::NotFound("organization not found"))?;
            return Ok(Some((org.id().clone(), org.name().to_string())));
        }

        let orgs = self.backend.list_organizations().await?;
        Ok(orgs
            .into_iter()
            .next()
            .map(|o| (o.id().clone(), o.name().to_string())))
    }

    pub(crate) async fn resolve_required_org(
        &self,
        requested: Option<&OrgId>,
    ) -> Result<OrgId, OwnerError> {
        if let Some(org_id) = requested {
            let exists = self.backend.get_organization(org_id).await?.is_some();
            if !exists {
                return Err(OwnerError::NotFound("organization not found"));
            }
            return Ok(org_id.clone());
        }

        let orgs = self.backend.list_organizations().await?;
        orgs.into_iter()
            .next()
            .map(|o| o.id().clone())
            .ok_or(OwnerError::NotFound("no organization configured"))
    }
}
