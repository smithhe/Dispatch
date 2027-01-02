//! Core Decision Inbox card aggregate, deserialization, context binding, and accessors.

use serde::{Deserialize, Serialize};

use crate::ids::{AgentId, DecisionCardId, OrgId, ProductId, ProjectId, TicketId};

use super::error::{DecisionError, validate_non_empty};
use super::kind::DecisionCardKind;
use super::resolution::{DecisionResolutionRecord, validate_resolution_record};

#[derive(Deserialize)]
struct RawDecisionCard {
    id: DecisionCardId,
    org_id: OrgId,
    product_id: ProductId,
    #[serde(default)]
    project_id: Option<ProjectId>,
    #[serde(default)]
    ticket_id: Option<TicketId>,
    #[serde(default)]
    requested_by: Option<AgentId>,
    title: String,
    kind: DecisionCardKind,
    #[serde(default)]
    resolution: Option<DecisionResolutionRecord>,
}

/// Decision Inbox card enforcing kind-safe operator resolutions and exact-plan SHA verification.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawDecisionCard")]
pub struct DecisionCard {
    pub(super) id: DecisionCardId,
    pub(super) org_id: OrgId,
    pub(super) product_id: ProductId,
    project_id: Option<ProjectId>,
    ticket_id: Option<TicketId>,
    requested_by: Option<AgentId>,
    title: String,
    pub(super) kind: DecisionCardKind,
    pub(super) resolution: Option<DecisionResolutionRecord>,
}

impl TryFrom<RawDecisionCard> for DecisionCard {
    type Error = DecisionError;

    fn try_from(raw: RawDecisionCard) -> Result<Self, Self::Error> {
        let mut card = Self::new(raw.id, raw.org_id, raw.product_id, raw.title, raw.kind)?;
        card.project_id = raw.project_id;
        card.ticket_id = raw.ticket_id;
        card.requested_by = raw.requested_by;
        if let Some(record) = raw.resolution {
            validate_resolution_record(&card.id, &card.kind, card.requested_by.as_ref(), &record)?;
            card.resolution = Some(record);
        }
        Ok(card)
    }
}

impl DecisionCard {
    pub fn new(
        id: DecisionCardId,
        org_id: OrgId,
        product_id: ProductId,
        title: impl Into<String>,
        kind: DecisionCardKind,
    ) -> Result<Self, DecisionError> {
        let title = title.into();
        validate_non_empty("decision card title", &title)?;
        kind.validate()?;
        Ok(Self {
            id,
            org_id,
            product_id,
            project_id: None,
            ticket_id: None,
            requested_by: None,
            title,
            kind,
            resolution: None,
        })
    }

    /// Attaches project, ticket, and requesting-agent context to a pending card.
    ///
    /// Returns [`DecisionError::AlreadyResolved`] if called after resolution so requester
    /// attribution cannot be altered post-approval.
    pub fn with_context(
        mut self,
        project_id: Option<ProjectId>,
        ticket_id: Option<TicketId>,
        requested_by: Option<AgentId>,
    ) -> Result<Self, DecisionError> {
        if self.resolution.is_some() {
            return Err(DecisionError::AlreadyResolved(self.id));
        }
        self.project_id = project_id;
        self.ticket_id = ticket_id;
        self.requested_by = requested_by;
        Ok(self)
    }

    pub fn id(&self) -> &DecisionCardId {
        &self.id
    }

    pub fn org_id(&self) -> &OrgId {
        &self.org_id
    }

    pub fn product_id(&self) -> &ProductId {
        &self.product_id
    }

    pub fn project_id(&self) -> Option<&ProjectId> {
        self.project_id.as_ref()
    }

    pub fn ticket_id(&self) -> Option<&TicketId> {
        self.ticket_id.as_ref()
    }

    pub fn requested_by(&self) -> Option<&AgentId> {
        self.requested_by.as_ref()
    }

    pub fn title(&self) -> &str {
        &self.title
    }

    pub fn kind(&self) -> &DecisionCardKind {
        &self.kind
    }

    pub fn resolution(&self) -> Option<&DecisionResolutionRecord> {
        self.resolution.as_ref()
    }

    pub const fn is_pending(&self) -> bool {
        self.resolution.is_none()
    }

    pub(super) fn apply_resolution(
        &mut self,
        record: DecisionResolutionRecord,
    ) -> Result<(), DecisionError> {
        if self.resolution.is_some() {
            return Err(DecisionError::AlreadyResolved(self.id.clone()));
        }
        validate_resolution_record(&self.id, &self.kind, self.requested_by.as_ref(), &record)?;
        self.resolution = Some(record);
        Ok(())
    }
}
