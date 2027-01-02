//! Monotonic event watermarks and per-resource catch-up floors.

use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use serde::{Deserialize, Serialize};

use super::events::ResourceKind;

/// Monotonic watermark tracker used to drive missed-event gap recovery across disconnects.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WatermarkTracker {
    watermark: Option<DateTime<Utc>>,
}

impl WatermarkTracker {
    pub const fn new(initial: Option<DateTime<Utc>>) -> Self {
        Self { watermark: initial }
    }

    pub const fn current(&self) -> Option<DateTime<Utc>> {
        self.watermark
    }

    pub fn observe(&mut self, ts: DateTime<Utc>) {
        self.watermark = Some(match self.watermark {
            Some(existing) if existing > ts => existing,
            _ => ts,
        });
    }
}

/// Per-resource monotonic watermarks used to prevent cross-resource event skipping during
/// catch-up and to preserve unrecovered disconnect floors across catch-up retries.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceWatermarks {
    pub issues: Option<DateTime<Utc>>,
    pub comments: Option<DateTime<Utc>>,
    pub projects: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_sessions: Option<DateTime<Utc>>,
}

impl ResourceWatermarks {
    pub const fn uniform(ts: Option<DateTime<Utc>>) -> Self {
        Self {
            issues: ts,
            comments: ts,
            projects: ts,
            agent_sessions: None,
        }
    }

    pub const fn uniform_with_agent_sessions(ts: Option<DateTime<Utc>>) -> Self {
        Self {
            issues: ts,
            comments: ts,
            projects: ts,
            agent_sessions: ts,
        }
    }

    pub fn observe(&mut self, resource: ResourceKind, ts: DateTime<Utc>) {
        let slot = match resource {
            ResourceKind::Issue => &mut self.issues,
            ResourceKind::Comment => &mut self.comments,
            ResourceKind::Project => &mut self.projects,
            ResourceKind::AgentSession => &mut self.agent_sessions,
            ResourceKind::AgentActivity | ResourceKind::Unknown => return,
        };
        *slot = Some(match *slot {
            Some(existing) if existing > ts => existing,
            _ => ts,
        });
    }

    pub const fn get(&self, resource: ResourceKind) -> Option<DateTime<Utc>> {
        match resource {
            ResourceKind::Issue => self.issues,
            ResourceKind::Comment => self.comments,
            ResourceKind::Project => self.projects,
            ResourceKind::AgentSession => self.agent_sessions,
            ResourceKind::AgentActivity | ResourceKind::Unknown => None,
        }
    }

    pub fn set(&mut self, resource: ResourceKind, value: Option<DateTime<Utc>>) {
        match resource {
            ResourceKind::Issue => self.issues = value,
            ResourceKind::Comment => self.comments = value,
            ResourceKind::Project => self.projects = value,
            ResourceKind::AgentSession => self.agent_sessions = value,
            ResourceKind::AgentActivity | ResourceKind::Unknown => {}
        }
    }

    pub fn overall_max(&self) -> Option<DateTime<Utc>> {
        [
            self.issues,
            self.comments,
            self.projects,
            self.agent_sessions,
        ]
        .into_iter()
        .flatten()
        .max()
    }

    pub fn overall_min(&self) -> Option<DateTime<Utc>> {
        [
            self.issues,
            self.comments,
            self.projects,
            self.agent_sessions,
        ]
        .into_iter()
        .flatten()
        .min()
    }

    /// Returns this resource's own watermark, or falls back to the minimum observed watermark
    /// across sibling resources so resources that have not yet seen a live event are still
    /// queried during gap recovery.
    pub fn effective_for(&self, resource: ResourceKind) -> Option<DateTime<Utc>> {
        self.get(resource).or_else(|| self.overall_min())
    }

    /// Records any newly observed live watermarks into this pending recovery floor without
    /// advancing or overwriting an older unrecovered floor.
    pub fn merge_floor(&mut self, live: &Self) {
        if self.issues.is_none() {
            self.issues = live.effective_for(ResourceKind::Issue);
        }
        if self.comments.is_none() {
            self.comments = live.effective_for(ResourceKind::Comment);
        }
        if self.projects.is_none() {
            self.projects = live.effective_for(ResourceKind::Project);
        }
        if self.agent_sessions.is_none() && live.agent_sessions.is_some() {
            self.agent_sessions = live.agent_sessions;
        }
    }

    /// Returns a copy shifted earlier by `overlap` (bounded overlap lookback backed by
    /// `DedupeCache`) for catch-up queries.
    pub fn with_overlap(&self, overlap: Duration) -> Self {
        let delta = ChronoDuration::from_std(overlap).unwrap_or_else(|_| ChronoDuration::zero());
        Self {
            issues: self.issues.map(|ts| ts - delta),
            comments: self.comments.map(|ts| ts - delta),
            projects: self.projects.map(|ts| ts - delta),
            agent_sessions: self.agent_sessions.map(|ts| ts - delta),
        }
    }

    /// Returns the per-resource minimum across `self` and `other`, so exporting a checkpoint
    /// preserves any older unrecovered floor in `pending_catchup` alongside `live_watermarks`.
    pub fn min_with(&self, other: &Self) -> Self {
        let pick_min = |a: Option<DateTime<Utc>>, b: Option<DateTime<Utc>>| match (a, b) {
            (Some(x), Some(y)) => Some(x.min(y)),
            (Some(x), None) | (None, Some(x)) => Some(x),
            (None, None) => None,
        };
        Self {
            issues: pick_min(self.issues, other.issues),
            comments: pick_min(self.comments, other.comments),
            projects: pick_min(self.projects, other.projects),
            agent_sessions: pick_min(self.agent_sessions, other.agent_sessions),
        }
    }

    /// Clears slots whose stored recovery floor still matches a non-None slot in `completed`.
    pub fn clear_matching(&mut self, completed: &Self) {
        if completed.issues.is_some() && self.issues == completed.issues {
            self.issues = None;
        }
        if completed.comments.is_some() && self.comments == completed.comments {
            self.comments = None;
        }
        if completed.projects.is_some() && self.projects == completed.projects {
            self.projects = None;
        }
        if completed.agent_sessions.is_some() && self.agent_sessions == completed.agent_sessions {
            self.agent_sessions = None;
        }
    }

    /// Returns a subset containing only the slots whose resource appears in `resources`.
    pub fn select_resources(&self, resources: &[ResourceKind]) -> Self {
        Self {
            issues: if resources.contains(&ResourceKind::Issue) {
                self.issues
            } else {
                None
            },
            comments: if resources.contains(&ResourceKind::Comment) {
                self.comments
            } else {
                None
            },
            projects: if resources.contains(&ResourceKind::Project) {
                self.projects
            } else {
                None
            },
            agent_sessions: if resources.contains(&ResourceKind::AgentSession) {
                self.agent_sessions
            } else {
                None
            },
        }
    }

    pub const fn is_empty(&self) -> bool {
        self.issues.is_none()
            && self.comments.is_none()
            && self.projects.is_none()
            && self.agent_sessions.is_none()
    }
}
