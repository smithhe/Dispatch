//! Ticket assignment expectations and detection of external reassignments.

use crate::linear_subscriptions::LinearIssueEventSnapshot;
use crate::linear_sync::ExternalStopReason;
use crate::linear_sync::graphql::LinearGraphqlClient;
use crate::linear_sync::store::SyncStore;

use super::types::{LinearSyncEngine, TicketAssignmentExpectation, TrackedAssignment};

impl<G, S> LinearSyncEngine<G, S>
where
    G: LinearGraphqlClient,
    S: SyncStore,
{
    /// Records the Linear delegate/assignee identity expected for an active ticket so external
    /// mid-run reassignment triggers `Stop Ticket` cancellation + hold.
    pub fn register_ticket_assignment(
        &self,
        linear_issue_id: impl Into<String>,
        expectation: TicketAssignmentExpectation,
    ) {
        self.state
            .lock()
            .expect("lock sync state")
            .expected_assignments
            .insert(
                linear_issue_id.into(),
                TrackedAssignment {
                    expectation,
                    delegate_from_default_actor: false,
                },
            );
    }

    pub(crate) fn detect_assignment_change(
        &self,
        linear_issue_id: &str,
        snapshot: &LinearIssueEventSnapshot,
        enforce_default_actor: bool,
    ) -> Option<ExternalStopReason> {
        let tracked = self
            .state
            .lock()
            .expect("lock sync state")
            .expected_assignments
            .get(linear_issue_id)
            .cloned();

        // Distinguish a tracked ticket (explicitly registered or previously derived from the
        // default actor) from an untracked ticket (which falls back to `config.dispatch_actor_id`
        // while actively executing in `InProgress`).
        let expected_delegate = match tracked.as_ref() {
            Some(t) => t.expectation.expected_delegate_id.clone(),
            None if enforce_default_actor => self.config.dispatch_actor_id.clone(),
            None => None,
        };

        if snapshot.has_delegate_field
            && expected_delegate.is_some()
            && snapshot.delegate_id != expected_delegate
        {
            return Some(ExternalStopReason::DelegateReassigned {
                expected_delegate,
                observed_delegate: snapshot.delegate_id.clone(),
            });
        }

        if let Some(ref t) = tracked
            && snapshot.has_assignee_field
            && t.expectation.expected_assignee_id.is_some()
            && snapshot.assignee_id != t.expectation.expected_assignee_id
        {
            return Some(ExternalStopReason::AssigneeReassigned {
                expected_assignee: t.expectation.expected_assignee_id.clone(),
                observed_assignee: snapshot.assignee_id.clone(),
            });
        }

        None
    }

    pub(crate) fn anchor_default_actor_expectation(&self, linear_issue_id: &str) {
        if let Some(ref actor_id) = self.config.dispatch_actor_id {
            self.state
                .lock()
                .expect("lock sync state")
                .expected_assignments
                .entry(linear_issue_id.to_string())
                .or_insert_with(|| TrackedAssignment {
                    expectation: TicketAssignmentExpectation {
                        expected_delegate_id: Some(actor_id.clone()),
                        expected_assignee_id: None,
                    },
                    delegate_from_default_actor: true,
                });
        }
    }

    pub(crate) fn update_assignment_expectation_from_snapshot(
        &self,
        linear_issue_id: &str,
        snapshot: &LinearIssueEventSnapshot,
    ) {
        let mut state = self.state.lock().expect("lock sync state");
        let existing = state.expected_assignments.get(linear_issue_id);
        let delegate_enforced = existing.map_or(self.config.dispatch_actor_id.is_some(), |t| {
            t.expectation.expected_delegate_id.is_some()
        });
        let assignee_enforced =
            existing.is_some_and(|t| t.expectation.expected_assignee_id.is_some());

        if !delegate_enforced && !assignee_enforced {
            return;
        }

        let from_default_actor = existing.map_or(self.config.dispatch_actor_id.is_some(), |t| {
            t.delegate_from_default_actor
        });
        let entry = state
            .expected_assignments
            .entry(linear_issue_id.to_string())
            .or_insert_with(|| TrackedAssignment {
                expectation: TicketAssignmentExpectation::default(),
                delegate_from_default_actor: from_default_actor,
            });
        if snapshot.has_delegate_field && delegate_enforced {
            entry.expectation.expected_delegate_id = snapshot.delegate_id.clone();
        }
        if snapshot.has_assignee_field && assignee_enforced {
            entry.expectation.expected_assignee_id = snapshot.assignee_id.clone();
        }
    }

    pub(crate) fn rearm_default_actor_on_enter_in_progress(&self, linear_issue_id: &str) {
        let Some(ref actor_id) = self.config.dispatch_actor_id else {
            return;
        };
        let mut state = self.state.lock().expect("lock sync state");
        let should_remove = match state.expected_assignments.get_mut(linear_issue_id) {
            Some(tracked) if tracked.delegate_from_default_actor => {
                if tracked.expectation.expected_assignee_id.is_none() {
                    true
                } else {
                    tracked.expectation.expected_delegate_id = Some(actor_id.clone());
                    false
                }
            }
            _ => false,
        };
        if should_remove {
            state.expected_assignments.remove(linear_issue_id);
        }
    }

    pub(crate) fn rearm_default_actor_from_snapshot(
        &self,
        linear_issue_id: &str,
        snapshot: &LinearIssueEventSnapshot,
    ) {
        let Some(ref actor_id) = self.config.dispatch_actor_id else {
            return;
        };
        if !snapshot.has_delegate_field
            || snapshot.delegate_id.as_deref() != Some(actor_id.as_str())
        {
            return;
        }
        let mut state = self.state.lock().expect("lock sync state");
        let should_remove = match state.expected_assignments.get_mut(linear_issue_id) {
            Some(tracked) if tracked.delegate_from_default_actor => {
                if tracked.expectation.expected_assignee_id.is_none() {
                    true
                } else {
                    tracked.expectation.expected_delegate_id = Some(actor_id.clone());
                    false
                }
            }
            _ => false,
        };
        if should_remove {
            state.expected_assignments.remove(linear_issue_id);
        }
    }
}
