//! Bounded outage mutation queue (with per-ticket coalescing, capacity reservation, and
//! sequence-tracked FIFO eviction) and multi-slot short-lived outbound echo suppression cache.

use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use dispatch_core::{OrgId, TeamId, TicketId, TicketStage};
use serde::{Deserialize, Serialize};

use super::LinearBidirectionalError;

/// Maximum number of recent outbound write markers retained per Linear issue so rapid
/// back-to-back transitions (e.g. `Ready -> InProgress -> InReview`) keep prior echoes recognized.
const MAX_ECHO_MARKERS_PER_ISSUE: usize = 8;

/// Overflow backpressure policy for [`OutageMutationQueue`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutageOverflowPolicy {
    /// Fail closed with [`LinearBidirectionalError::OutageQueueFull`] when the buffer is full.
    RejectNew,
    /// Evict the oldest buffered ticket mutation to make room for the newest mutation.
    DropOldest,
}

/// An outbound Dispatch-to-Linear ticket mutation buffered locally during a Linear outage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BufferedOutboundMutation {
    pub org_id: OrgId,
    pub team_id: TeamId,
    pub ticket_id: TicketId,
    pub linear_issue_id: String,
    pub target_stage: TicketStage,
    pub target_linear_state_id: String,
    /// The canonical Dispatch stage Linear was believed to hold before this local outage write,
    /// used on reconnect to detect external edits made in Linear while Dispatch was disconnected.
    pub expected_prior_stage: Option<TicketStage>,
    /// Whether the ticket (or its descendant subtree) had an active execution when this outage
    /// mutation was buffered while leaving `InProgress`, preserving `dispatch_actor_id`
    /// reassignment detection across run completion and restarts until reconciliation resolves.
    #[serde(default)]
    pub had_active_execution: bool,
    pub enqueued_at: DateTime<Utc>,
    /// Number of subsequent local transitions coalesced onto this ticket entry.
    pub coalesced_count: u32,
}

#[derive(Debug, Clone)]
struct QueuedMutation {
    mutation: BufferedOutboundMutation,
    seq: u64,
}

/// Outcome of enqueueing a mutation into [`OutageMutationQueue`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnqueueOutcome {
    /// `true` if this mutation coalesced onto an already-buffered entry for the same ticket.
    pub coalesced: bool,
    /// Any older ticket mutations evicted under [`OutageOverflowPolicy::DropOldest`] (including
    /// their `linear_issue_id` so durable outbox cleanup can synchronize per issue).
    pub evicted: Vec<BufferedOutboundMutation>,
    /// The resulting buffered entry stored in the queue (reflecting any coalesced baseline).
    pub stored: BufferedOutboundMutation,
}

/// Bounded FIFO buffer for outbound Linear mutations during outages, coalescing repeated
/// transitions for the same `(org_id, ticket_id)` in place with sequence-tracked ordering,
/// pre-commit capacity reservation, and active-reconciliation pinning.
#[derive(Debug, Clone)]
pub struct OutageMutationQueue {
    max_entries: usize,
    overflow_policy: OutageOverflowPolicy,
    entries: HashMap<(OrgId, TicketId), QueuedMutation>,
    order: VecDeque<((OrgId, TicketId), u64)>,
    reserved_keys: HashSet<(OrgId, TicketId)>,
    pinned_keys: HashMap<(OrgId, TicketId), usize>,
    next_seq: u64,
    evicted_count: u64,
}

impl OutageMutationQueue {
    pub fn new(max_entries: usize, overflow_policy: OutageOverflowPolicy) -> Self {
        Self {
            max_entries: max_entries.max(1),
            overflow_policy,
            entries: HashMap::new(),
            order: VecDeque::new(),
            reserved_keys: HashSet::new(),
            pinned_keys: HashMap::new(),
            next_seq: 0,
            evicted_count: 0,
        }
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub const fn capacity(&self) -> usize {
        self.max_entries
    }

    pub const fn evicted_count(&self) -> u64 {
        self.evicted_count
    }

    /// Returns `true` when at least one outbound caller has reserved a slot and has not yet
    /// committed or cancelled its mutation.
    pub fn has_pending_reservations(&self) -> bool {
        !self.reserved_keys.is_empty()
    }

    /// Returns `true` if `(org_id, ticket_id)` currently holds an active slot reservation.
    pub fn is_reserved(&self, org_id: &OrgId, ticket_id: &TicketId) -> bool {
        self.reserved_keys
            .contains(&(org_id.clone(), ticket_id.clone()))
    }

    /// Pins `(org_id, ticket_id)` while reconciliation is actively flushing or resolving a
    /// conflict on it so concurrent [`OutageOverflowPolicy::DropOldest`] enqueues cannot evict
    /// the entry mid-flight.
    pub fn pin_reconciling(&mut self, org_id: &OrgId, ticket_id: &TicketId) {
        let count = self
            .pinned_keys
            .entry((org_id.clone(), ticket_id.clone()))
            .or_insert(0);
        *count = count.saturating_add(1);
    }

    /// Releases a reconciliation pin previously acquired via [`Self::pin_reconciling`].
    pub fn unpin_reconciling(&mut self, org_id: &OrgId, ticket_id: &TicketId) {
        let key = (org_id.clone(), ticket_id.clone());
        if let Some(count) = self.pinned_keys.get_mut(&key) {
            if *count <= 1 {
                self.pinned_keys.remove(&key);
            } else {
                *count -= 1;
            }
        }
    }

    /// Returns `true` if `(org_id, ticket_id)` is currently protected by either an in-flight
    /// writer slot reservation or an active reconciliation pin.
    pub fn is_protected(&self, org_id: &OrgId, ticket_id: &TicketId) -> bool {
        let key = (org_id.clone(), ticket_id.clone());
        self.reserved_keys.contains(&key) || self.pinned_keys.contains_key(&key)
    }

    /// Reserves a slot for `(org_id, ticket_id)` before committing a local workflow update so
    /// [`OutageOverflowPolicy::RejectNew`] fails closed before mutating the database, and
    /// reconciliation waits for in-flight reservations before transitioning to `Healthy`.
    pub fn reserve_slot(
        &mut self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<(), LinearBidirectionalError> {
        let key = (org_id.clone(), ticket_id.clone());
        if self.entries.contains_key(&key) {
            self.reserved_keys.insert(key);
            return Ok(());
        }
        if self.reserved_keys.contains(&key) {
            return Ok(());
        }
        let extra_reserved = self
            .reserved_keys
            .iter()
            .filter(|k| !self.entries.contains_key(*k))
            .count();
        if self.entries.len().saturating_add(extra_reserved) >= self.max_entries
            && self.overflow_policy == OutageOverflowPolicy::RejectNew
        {
            return Err(LinearBidirectionalError::OutageQueueFull {
                capacity: self.max_entries,
            });
        }
        self.reserved_keys.insert(key);
        Ok(())
    }

    /// Releases a previously acquired slot reservation if local persistence failed.
    pub fn cancel_reservation(&mut self, org_id: &OrgId, ticket_id: &TicketId) {
        self.reserved_keys
            .remove(&(org_id.clone(), ticket_id.clone()));
    }

    /// Rehydrates persisted durable outbox rows on startup without rejecting on capacity,
    /// evicting older durable entries, or bumping `coalesced_count`.
    pub fn rehydrate(&mut self, mutations: Vec<BufferedOutboundMutation>) -> usize {
        let mut loaded = 0_usize;
        for mutation in mutations {
            let key = (mutation.org_id.clone(), mutation.ticket_id.clone());
            self.reserved_keys.remove(&key);
            if let Some(existing) = self.entries.get_mut(&key) {
                existing.mutation = mutation;
            } else {
                self.next_seq = self.next_seq.saturating_add(1);
                let seq = self.next_seq;
                self.order.push_back((key.clone(), seq));
                self.entries.insert(key, QueuedMutation { mutation, seq });
            }
            loaded = loaded.saturating_add(1);
        }
        self.compact_order_if_needed();
        loaded
    }

    /// Buffers `mutation`, coalescing in place if a pending mutation already exists for the same
    /// `(org_id, ticket_id)` while preserving the original `expected_prior_stage` baseline.
    pub fn enqueue(
        &mut self,
        mutation: BufferedOutboundMutation,
    ) -> Result<EnqueueOutcome, LinearBidirectionalError> {
        let key = (mutation.org_id.clone(), mutation.ticket_id.clone());
        let had_reservation = self.reserved_keys.remove(&key);

        if let Some(existing) = self.entries.get_mut(&key) {
            existing.mutation.team_id = mutation.team_id;
            existing.mutation.linear_issue_id = mutation.linear_issue_id;
            existing.mutation.target_stage = mutation.target_stage;
            existing.mutation.target_linear_state_id = mutation.target_linear_state_id;
            existing.mutation.enqueued_at = mutation.enqueued_at;
            existing.mutation.coalesced_count = existing.mutation.coalesced_count.saturating_add(1);
            if existing.mutation.expected_prior_stage.is_none() {
                existing.mutation.expected_prior_stage = mutation.expected_prior_stage;
            }
            existing.mutation.had_active_execution |= mutation.had_active_execution;
            return Ok(EnqueueOutcome {
                coalesced: true,
                evicted: Vec::new(),
                stored: existing.mutation.clone(),
            });
        }

        let mut evicted = Vec::new();
        match self.overflow_policy {
            OutageOverflowPolicy::RejectNew => {
                let extra_reserved = self
                    .reserved_keys
                    .iter()
                    .filter(|k| !self.entries.contains_key(*k))
                    .count();
                let limit_reached = if had_reservation {
                    // Slot was reserved up front; only check actual entries length.
                    self.entries.len() >= self.max_entries
                } else {
                    self.entries.len().saturating_add(extra_reserved) >= self.max_entries
                };
                if limit_reached {
                    return Err(LinearBidirectionalError::OutageQueueFull {
                        capacity: self.max_entries,
                    });
                }
            }
            OutageOverflowPolicy::DropOldest => {
                // Evict oldest unprotected entries until `entries.len() < max_entries` so any
                // temporary overshoot while existing keys were reserved/pinned shrinks back to
                // `max_entries` once those keys release.
                while self.entries.len() >= self.max_entries {
                    let Some(pos) = self.order.iter().position(|(k, seq)| {
                        !self.reserved_keys.contains(k)
                            && !self.pinned_keys.contains_key(k)
                            && self.entries.get(k).is_some_and(|e| e.seq == *seq)
                    }) else {
                        break;
                    };
                    if let Some((oldest_key, _)) = self.order.remove(pos)
                        && let Some(removed) = self.entries.remove(&oldest_key)
                    {
                        self.evicted_count = self.evicted_count.saturating_add(1);
                        evicted.push(removed.mutation);
                    }
                }
            }
        }

        self.next_seq = self.next_seq.saturating_add(1);
        let seq = self.next_seq;
        self.order.push_back((key.clone(), seq));
        let stored = mutation.clone();
        self.entries.insert(key, QueuedMutation { mutation, seq });
        self.compact_order_if_needed();
        Ok(EnqueueOutcome {
            coalesced: false,
            evicted,
            stored,
        })
    }

    /// Peeks at the oldest buffered mutation in FIFO order without removing it.
    pub fn peek_front(&mut self) -> Option<&BufferedOutboundMutation> {
        while let Some((key, seq)) = self.order.front() {
            if self.entries.get(key).is_some_and(|e| e.seq == *seq) {
                return self.entries.get(key).map(|q| &q.mutation);
            }
            self.order.pop_front();
        }
        None
    }

    /// Looks up a buffered entry by `(org_id, ticket_id)` without removing it.
    pub fn get(&self, org_id: &OrgId, ticket_id: &TicketId) -> Option<&BufferedOutboundMutation> {
        self.entries
            .get(&(org_id.clone(), ticket_id.clone()))
            .map(|q| &q.mutation)
    }

    /// Removes a specific `(org_id, ticket_id)` entry from both the map and FIFO order queue.
    pub fn remove(
        &mut self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Option<BufferedOutboundMutation> {
        let key = (org_id.clone(), ticket_id.clone());
        self.order.retain(|(k, _)| k != &key);
        self.entries.remove(&key).map(|q| q.mutation)
    }

    /// Pops and returns the oldest buffered mutation in FIFO order.
    pub fn pop_front(&mut self) -> Option<BufferedOutboundMutation> {
        while let Some((key, seq)) = self.order.pop_front() {
            if self.entries.get(&key).is_some_and(|e| e.seq == seq) {
                return self.entries.remove(&key).map(|q| q.mutation);
            }
        }
        None
    }

    /// Removes and returns all buffered mutations in FIFO order.
    pub fn drain_all(&mut self) -> Vec<BufferedOutboundMutation> {
        let mut drained = Vec::with_capacity(self.entries.len());
        while let Some(mutation) = self.pop_front() {
            drained.push(mutation);
        }
        drained
    }

    /// Re-inserts un-flushed mutations at the front of the queue (preserving original order)
    /// when a reconnect flush is interrupted by a transport failure.
    pub fn requeue_front(&mut self, remaining: Vec<BufferedOutboundMutation>) {
        for mutation in remaining.into_iter().rev() {
            let key = (mutation.org_id.clone(), mutation.ticket_id.clone());
            if let Some(newer) = self.entries.get_mut(&key) {
                if mutation.expected_prior_stage.is_some() {
                    newer.mutation.expected_prior_stage = mutation.expected_prior_stage;
                }
                newer.mutation.had_active_execution |= mutation.had_active_execution;
                continue;
            }
            self.next_seq = self.next_seq.saturating_add(1);
            let seq = self.next_seq;
            self.order.push_front((key.clone(), seq));
            self.entries.insert(key, QueuedMutation { mutation, seq });
        }
        self.compact_order_if_needed();
    }

    /// Looks up a buffered entry matching `linear_issue_id` without removing it.
    pub fn find_by_linear_issue_id(
        &self,
        linear_issue_id: &str,
    ) -> Option<&BufferedOutboundMutation> {
        self.entries
            .values()
            .find(|v| v.mutation.linear_issue_id == linear_issue_id)
            .map(|v| &v.mutation)
    }

    /// Drops any buffered entry matching `linear_issue_id` from both the map and FIFO order queue.
    pub fn remove_by_linear_issue_id(
        &mut self,
        linear_issue_id: &str,
    ) -> Option<BufferedOutboundMutation> {
        let found_key = self
            .entries
            .iter()
            .find(|(_, v)| v.mutation.linear_issue_id == linear_issue_id)
            .map(|(k, _)| k.clone())?;
        self.order.retain(|(k, _)| k != &found_key);
        self.entries.remove(&found_key).map(|q| q.mutation)
    }

    fn compact_order_if_needed(&mut self) {
        if self.order.len() > self.max_entries.saturating_mul(4).max(16) {
            self.order
                .retain(|(k, seq)| self.entries.get(k).is_some_and(|e| e.seq == *seq));
        }
    }
}

/// Outcome of checking an inbound Linear state update against [`EchoSuppressionCache`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EchoMatchResult {
    /// Matches a recent Dispatch outbound write and should be suppressed as an echo.
    Echo,
    /// Strictly older than a confirmed Dispatch outbound write on the same issue (delayed pre-write
    /// frame); must be ignored without invalidating newer markers or reverting state.
    Stale,
    /// Does not match any active Dispatch outbound write (treat as an external edit).
    External,
}

#[derive(Debug, Clone)]
struct EchoMarker {
    target_linear_state_id: String,
    server_updated_at: Option<DateTime<Utc>>,
    recorded_at: Instant,
    seq: u64,
}

/// Bounded TTL cache of Dispatch's own outbound Linear writes (retaining multiple recent markers
/// per issue) used to suppress subscription echoes and ignore stale pre-write frames without
/// misclassifying genuine external edits.
#[derive(Debug, Clone)]
pub struct EchoSuppressionCache {
    max_entries: usize,
    ttl: Duration,
    by_issue: HashMap<String, VecDeque<EchoMarker>>,
    order: VecDeque<(String, u64)>,
    total_markers: usize,
    next_seq: u64,
}

impl EchoSuppressionCache {
    pub fn new(max_entries: usize, ttl: Duration) -> Self {
        Self {
            max_entries: max_entries.max(1),
            ttl,
            by_issue: HashMap::new(),
            order: VecDeque::new(),
            total_markers: 0,
            next_seq: 0,
        }
    }

    /// Records an in-flight outbound write before the GraphQL HTTP RPC returns so fast WebSocket
    /// echoes arriving ahead of the HTTP response are still suppressed. Returns the sequence token
    /// used to stamp or cancel the marker once the RPC finishes.
    pub fn record_pending(
        &mut self,
        linear_issue_id: impl Into<String>,
        target_linear_state_id: impl Into<String>,
    ) -> u64 {
        self.record_pending_at(linear_issue_id, target_linear_state_id, Instant::now())
    }

    pub fn record_pending_at(
        &mut self,
        linear_issue_id: impl Into<String>,
        target_linear_state_id: impl Into<String>,
        now: Instant,
    ) -> u64 {
        self.evict_expired(now);
        let issue_id = linear_issue_id.into();

        // Cap per-issue marker history first.
        if let Some(markers) = self.by_issue.get_mut(&issue_id)
            && markers.len() >= MAX_ECHO_MARKERS_PER_ISSUE
            && markers.pop_front().is_some()
        {
            self.total_markers = self.total_markers.saturating_sub(1);
        }

        // Enforce global capacity bound across all issues.
        while self.total_markers >= self.max_entries {
            let Some((oldest_issue, oldest_seq)) = self.order.pop_front() else {
                break;
            };
            self.remove_marker(&oldest_issue, oldest_seq);
        }

        self.next_seq = self.next_seq.saturating_add(1);
        let seq = self.next_seq;
        self.by_issue
            .entry(issue_id.clone())
            .or_default()
            .push_back(EchoMarker {
                target_linear_state_id: target_linear_state_id.into(),
                server_updated_at: None,
                recorded_at: now,
                seq,
            });
        self.total_markers = self.total_markers.saturating_add(1);
        self.order.push_back((issue_id, seq));

        if self.order.len() > self.max_entries.saturating_mul(4).max(16) {
            self.order.retain(|(issue, s)| {
                self.by_issue
                    .get(issue)
                    .is_some_and(|list| list.iter().any(|m| m.seq == *s))
            });
        }
        seq
    }

    /// Stamps the server `updatedAt` returned by `issueUpdate` onto a previously recorded marker.
    pub fn confirm(
        &mut self,
        linear_issue_id: &str,
        seq: u64,
        server_updated_at: Option<DateTime<Utc>>,
    ) {
        if let Some(markers) = self.by_issue.get_mut(linear_issue_id)
            && let Some(marker) = markers.iter_mut().find(|m| m.seq == seq)
        {
            marker.server_updated_at = server_updated_at;
        }
    }

    /// Removes a pending marker when the outbound `issueUpdate` RPC failed.
    pub fn cancel(&mut self, linear_issue_id: &str, seq: u64) {
        self.remove_marker(linear_issue_id, seq);
    }

    /// Explicitly invalidates all cached echo markers for `linear_issue_id` (e.g. after observing
    /// an external Linear edit to a different state).
    pub fn invalidate(&mut self, linear_issue_id: &str) {
        if let Some(removed) = self.by_issue.remove(linear_issue_id) {
            self.total_markers = self.total_markers.saturating_sub(removed.len());
        }
    }

    /// Prunes any cached echo markers for `linear_issue_id` targeting a state other than
    /// `keep_state_id` (e.g. when arming a `PendingLocalRepair`, so older in-TTL markers for
    /// earlier stages cannot falsely suppress an untimestamped external revert).
    pub fn retain_only_state(&mut self, linear_issue_id: &str, keep_state_id: &str) {
        let mut remove_key = false;
        if let Some(markers) = self.by_issue.get_mut(linear_issue_id) {
            let before = markers.len();
            markers.retain(|m| m.target_linear_state_id == keep_state_id);
            let removed = before.saturating_sub(markers.len());
            self.total_markers = self.total_markers.saturating_sub(removed);
            remove_key = markers.is_empty();
        }
        if remove_key {
            self.by_issue.remove(linear_issue_id);
        }
    }

    /// Checks whether an inbound issue state event matches a recent Dispatch outbound write,
    /// represents a stale pre-write event, or is an external edit.
    pub fn check_echo(
        &mut self,
        linear_issue_id: &str,
        observed_state_id: &str,
        event_updated_at: DateTime<Utc>,
        has_server_timestamp: bool,
    ) -> EchoMatchResult {
        self.check_echo_at(
            linear_issue_id,
            observed_state_id,
            event_updated_at,
            has_server_timestamp,
            Instant::now(),
        )
    }

    pub fn check_echo_at(
        &mut self,
        linear_issue_id: &str,
        observed_state_id: &str,
        event_updated_at: DateTime<Utc>,
        has_server_timestamp: bool,
        now: Instant,
    ) -> EchoMatchResult {
        self.evict_expired(now);
        let Some(markers) = self.by_issue.get(linear_issue_id) else {
            return EchoMatchResult::External;
        };

        // 1. Check whether the event matches an active (unexpired) outbound write's target state.
        //    When the inbound event lacks a server timestamp OR a marker has no confirmed
        //    `server_updated_at`, ONLY allow matching against the latest active marker
        //    (`markers.back()`) so superseded historical stages cannot falsely suppress a genuine
        //    external revert (e.g. `InProgress -> Ready`) as `Echo`.
        let latest_seq = markers.back().map(|m| m.seq);
        let matches_own_write = markers.iter().rev().any(|marker| {
            if now.saturating_duration_since(marker.recorded_at) >= self.ttl {
                return false;
            }
            if marker.target_linear_state_id != observed_state_id {
                return false;
            }
            match marker.server_updated_at {
                Some(expected_ts) if has_server_timestamp => event_updated_at <= expected_ts,
                _ => Some(marker.seq) == latest_seq,
            }
        });
        if matches_own_write {
            return EchoMatchResult::Echo;
        }

        // 2. If the event has a server timestamp strictly older than any confirmed outbound write
        //    on this issue, it is a delayed pre-write frame (never treat as external or invalidate
        //    newer markers).
        if has_server_timestamp {
            let older_than_confirmed = markers.iter().any(|marker| {
                now.saturating_duration_since(marker.recorded_at) < self.ttl
                    && marker
                        .server_updated_at
                        .is_some_and(|expected_ts| event_updated_at < expected_ts)
            });
            if older_than_confirmed {
                return EchoMatchResult::Stale;
            }
        }

        EchoMatchResult::External
    }

    /// Returns `true` when `linear_issue_id` has at least one unexpired confirmed outbound write
    /// marker carrying a server `updatedAt` timestamp.
    pub fn has_confirmed_marker(&self, linear_issue_id: &str) -> bool {
        let now = Instant::now();
        self.by_issue.get(linear_issue_id).is_some_and(|markers| {
            markers.iter().any(|marker| {
                now.saturating_duration_since(marker.recorded_at) < self.ttl
                    && marker.server_updated_at.is_some()
            })
        })
    }

    /// Returns `true` when `event_updated_at` is strictly older than an unexpired confirmed
    /// outbound write marker for `linear_issue_id`.
    pub fn is_older_than_confirmed(
        &self,
        linear_issue_id: &str,
        event_updated_at: DateTime<Utc>,
    ) -> bool {
        let now = Instant::now();
        self.by_issue.get(linear_issue_id).is_some_and(|markers| {
            markers.iter().any(|marker| {
                now.saturating_duration_since(marker.recorded_at) < self.ttl
                    && marker
                        .server_updated_at
                        .is_some_and(|expected_ts| event_updated_at < expected_ts)
            })
        })
    }

    pub fn len(&self) -> usize {
        self.total_markers
    }

    pub fn is_empty(&self) -> bool {
        self.total_markers == 0
    }

    fn remove_marker(&mut self, issue_id: &str, seq: u64) {
        let mut became_empty = false;
        if let Some(markers) = self.by_issue.get_mut(issue_id) {
            if let Some(pos) = markers.iter().position(|m| m.seq == seq) {
                markers.remove(pos);
                self.total_markers = self.total_markers.saturating_sub(1);
            }
            became_empty = markers.is_empty();
        }
        if became_empty {
            self.by_issue.remove(issue_id);
        }
    }

    fn evict_expired(&mut self, now: Instant) {
        while let Some((front_issue, front_seq)) = self.order.front() {
            let is_expired_head = self
                .by_issue
                .get(front_issue)
                .and_then(|list| list.iter().find(|m| m.seq == *front_seq))
                .map(|marker| now.saturating_duration_since(marker.recorded_at) >= self.ttl);
            match is_expired_head {
                Some(false) => break,
                Some(true) => {
                    let (issue, seq) = self.order.pop_front().expect("checked front");
                    self.remove_marker(&issue, seq);
                }
                None => {
                    self.order.pop_front();
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_mutation(
        ticket: &str,
        stage: TicketStage,
        state_id: &str,
        prior: TicketStage,
    ) -> BufferedOutboundMutation {
        BufferedOutboundMutation {
            org_id: OrgId::new("org_1").unwrap(),
            team_id: TeamId::new("team_1").unwrap(),
            ticket_id: TicketId::new(ticket).unwrap(),
            linear_issue_id: format!("lin-{ticket}"),
            target_stage: stage,
            target_linear_state_id: state_id.to_string(),
            expected_prior_stage: Some(prior),
            had_active_execution: false,
            enqueued_at: Utc::now(),
            coalesced_count: 0,
        }
    }

    #[test]
    fn outage_queue_coalesces_per_ticket_and_enforces_overflow_policy() {
        let mut queue = OutageMutationQueue::new(2, OutageOverflowPolicy::RejectNew);
        assert!(
            !queue
                .enqueue(sample_mutation(
                    "tkt_1",
                    TicketStage::InProgress,
                    "st-ip",
                    TicketStage::Ready
                ))
                .unwrap()
                .coalesced
        );
        assert!(
            queue
                .enqueue(sample_mutation(
                    "tkt_1",
                    TicketStage::InReview,
                    "st-ir",
                    TicketStage::InProgress
                ))
                .unwrap()
                .coalesced
        );
        assert_eq!(queue.len(), 1);

        assert!(
            !queue
                .enqueue(sample_mutation(
                    "tkt_2",
                    TicketStage::Ready,
                    "st-r",
                    TicketStage::Backlog
                ))
                .unwrap()
                .coalesced
        );
        let err = queue
            .enqueue(sample_mutation(
                "tkt_3",
                TicketStage::Ready,
                "st-r",
                TicketStage::Backlog,
            ))
            .unwrap_err();
        assert!(matches!(
            err,
            LinearBidirectionalError::OutageQueueFull { capacity: 2 }
        ));

        let drained = queue.drain_all();
        assert_eq!(drained.len(), 2);
        assert_eq!(drained[0].target_stage, TicketStage::InReview);
        assert_eq!(drained[0].expected_prior_stage, Some(TicketStage::Ready));
        assert_eq!(drained[0].coalesced_count, 1);

        // DropOldest evicts oldest entry, and remove_by_linear_issue_id cleans up stale order keys.
        let mut drop_q = OutageMutationQueue::new(2, OutageOverflowPolicy::DropOldest);
        drop_q
            .enqueue(sample_mutation(
                "tkt_1",
                TicketStage::Ready,
                "st-r",
                TicketStage::Backlog,
            ))
            .unwrap();
        drop_q
            .enqueue(sample_mutation(
                "tkt_2",
                TicketStage::Ready,
                "st-r",
                TicketStage::Backlog,
            ))
            .unwrap();
        assert!(drop_q.remove_by_linear_issue_id("lin-tkt_1").is_some());
        // Re-enqueue tkt_1 so tkt_2 is now the oldest entry.
        drop_q
            .enqueue(sample_mutation(
                "tkt_1",
                TicketStage::InProgress,
                "st-ip",
                TicketStage::Ready,
            ))
            .unwrap();
        // Adding tkt_3 must evict tkt_2 (true oldest), NOT the newly re-enqueued tkt_1!
        let outcome = drop_q
            .enqueue(sample_mutation(
                "tkt_3",
                TicketStage::Ready,
                "st-r",
                TicketStage::Backlog,
            ))
            .unwrap();
        assert_eq!(
            outcome
                .evicted
                .iter()
                .map(|m| m.ticket_id.as_str())
                .collect::<Vec<_>>(),
            vec!["tkt_2"]
        );
        let remaining: Vec<String> = drop_q
            .drain_all()
            .into_iter()
            .map(|m| m.ticket_id.as_str().to_string())
            .collect();
        assert_eq!(remaining, vec!["tkt_1".to_string(), "tkt_3".to_string()]);
    }

    #[test]
    fn echo_cache_retains_rapid_writes_and_classifies_pre_write_frames_as_stale() {
        let start = Instant::now();
        let t0 = DateTime::parse_from_rfc3339("2026-06-01T09:59:55Z")
            .unwrap()
            .with_timezone(&Utc);
        let t1 = DateTime::parse_from_rfc3339("2026-06-01T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let t2 = DateTime::parse_from_rfc3339("2026-06-01T10:00:02Z")
            .unwrap()
            .with_timezone(&Utc);
        let t3 = DateTime::parse_from_rfc3339("2026-06-01T10:00:05Z")
            .unwrap()
            .with_timezone(&Utc);

        let mut cache = EchoSuppressionCache::new(16, Duration::from_secs(30));
        let seq1 = cache.record_pending_at("iss-1", "st-in-progress", start);
        cache.confirm("iss-1", seq1, Some(t1));
        let seq2 = cache.record_pending_at("iss-1", "st-in-review", start + Duration::from_secs(1));
        cache.confirm("iss-1", seq2, Some(t2));

        // Delayed echo of the first rapid transition (`st-in-progress` at t1) is still suppressed!
        assert_eq!(
            cache.check_echo_at(
                "iss-1",
                "st-in-progress",
                t1,
                true,
                start + Duration::from_secs(2)
            ),
            EchoMatchResult::Echo
        );
        // Echo of the second transition (`st-in-review` at t2) is suppressed!
        assert_eq!(
            cache.check_echo_at(
                "iss-1",
                "st-in-review",
                t2,
                true,
                start + Duration::from_secs(2)
            ),
            EchoMatchResult::Echo
        );
        // Delayed pre-write frame (`st-ready` at t0 < t1/t2) is classified as Stale, NOT External!
        assert_eq!(
            cache.check_echo_at(
                "iss-1",
                "st-ready",
                t0,
                true,
                start + Duration::from_secs(2)
            ),
            EchoMatchResult::Stale
        );
        // Strictly newer external edit (`st-ready` at t3 > t2) is classified as External!
        assert_eq!(
            cache.check_echo_at(
                "iss-1",
                "st-ready",
                t3,
                true,
                start + Duration::from_secs(2)
            ),
            EchoMatchResult::External
        );
        // Expired marker is classified as External.
        assert_eq!(
            cache.check_echo_at(
                "iss-1",
                "st-in-review",
                t2,
                true,
                start + Duration::from_secs(35)
            ),
            EchoMatchResult::External
        );

        // Untimestamped external revert (`InProgress -> Ready`) after `Ready -> InProgress` MUST
        // NOT match the superseded historical `st-ready` marker!
        let mut revert_cache = EchoSuppressionCache::new(16, Duration::from_secs(30));
        let r1 = revert_cache.record_pending_at("iss-2", "st-ready", start);
        revert_cache.confirm("iss-2", r1, Some(t1));
        let r2 = revert_cache.record_pending_at(
            "iss-2",
            "st-in-progress",
            start + Duration::from_secs(1),
        );
        revert_cache.confirm("iss-2", r2, Some(t2));
        assert_eq!(
            revert_cache.check_echo_at(
                "iss-2",
                "st-ready",
                t3,
                false,
                start + Duration::from_secs(2)
            ),
            EchoMatchResult::External
        );
        // Latest marker (`st-in-progress`) still matches untimestamped echoes.
        assert_eq!(
            revert_cache.check_echo_at(
                "iss-2",
                "st-in-progress",
                t3,
                false,
                start + Duration::from_secs(2)
            ),
            EchoMatchResult::Echo
        );

        // Earlier `st-ready` push returning `updated_at: None` followed by `st-in-progress` at t2:
        // timestamped external revert `st-ready` at t3 > t2 MUST be External (not Echo)!
        let mut null_ts_cache = EchoSuppressionCache::new(16, Duration::from_secs(30));
        let n1 = null_ts_cache.record_pending_at("iss-3", "st-ready", start);
        null_ts_cache.confirm("iss-3", n1, None);
        let n2 = null_ts_cache.record_pending_at(
            "iss-3",
            "st-in-progress",
            start + Duration::from_secs(1),
        );
        null_ts_cache.confirm("iss-3", n2, Some(t2));
        assert_eq!(
            null_ts_cache.check_echo_at(
                "iss-3",
                "st-ready",
                t3,
                true,
                start + Duration::from_secs(2)
            ),
            EchoMatchResult::External
        );
    }

    #[test]
    fn outage_queue_rehydrate_reservations_and_drop_oldest_invariants() {
        let org = OrgId::new("org_1").unwrap();
        let t1 = TicketId::new("tkt_1").unwrap();
        let t2 = TicketId::new("tkt_2").unwrap();
        let t3 = TicketId::new("tkt_3").unwrap();

        // 1. Rehydrate loads > capacity without rejecting, evicting, or bumping coalesced_count.
        let mut reject_q = OutageMutationQueue::new(1, OutageOverflowPolicy::RejectNew);
        let mut m1 = sample_mutation("tkt_1", TicketStage::Ready, "st-r", TicketStage::Backlog);
        m1.coalesced_count = 2;
        let m2 = sample_mutation("tkt_2", TicketStage::Ready, "st-r", TicketStage::Backlog);
        assert_eq!(reject_q.rehydrate(vec![m1, m2]), 2);
        assert_eq!(reject_q.len(), 2);
        assert_eq!(reject_q.get(&org, &t1).unwrap().coalesced_count, 2);
        // Reserving an already-buffered key still records it in `reserved_keys`.
        reject_q.reserve_slot(&org, &t1).unwrap();
        assert!(reject_q.has_pending_reservations());
        reject_q.cancel_reservation(&org, &t1);
        assert!(!reject_q.has_pending_reservations());

        // 2. DropOldest never evicts prematurely when `entries.len() < max_entries` even if
        //    multiple concurrent callers hold reservations.
        let mut drop_q = OutageMutationQueue::new(2, OutageOverflowPolicy::DropOldest);
        drop_q
            .enqueue(sample_mutation(
                "tkt_1",
                TicketStage::Ready,
                "st-r",
                TicketStage::Backlog,
            ))
            .unwrap();
        drop_q.reserve_slot(&org, &t2).unwrap();
        drop_q.reserve_slot(&org, &t3).unwrap();
        let outcome = drop_q
            .enqueue(sample_mutation(
                "tkt_2",
                TicketStage::Ready,
                "st-r",
                TicketStage::Backlog,
            ))
            .unwrap();
        assert!(outcome.evicted.is_empty());
        assert_eq!(drop_q.len(), 2);
        assert_eq!(drop_q.evicted_count(), 0);
        drop_q.cancel_reservation(&org, &t3);
        assert!(!drop_q.has_pending_reservations());

        // 3. DropOldest skips keys holding an active reservation or reconciliation pin, and once
        //    protected keys release, subsequent enqueues shrink `entries.len()` back to `max_entries`.
        drop_q.reserve_slot(&org, &t1).unwrap();
        drop_q.pin_reconciling(&org, &t2);
        let overshoot = drop_q
            .enqueue(sample_mutation(
                "tkt_3",
                TicketStage::Ready,
                "st-r",
                TicketStage::Backlog,
            ))
            .unwrap();
        assert!(overshoot.evicted.is_empty());
        assert_eq!(drop_q.len(), 3);
        assert!(drop_q.get(&org, &t1).is_some());
        assert!(drop_q.get(&org, &t2).is_some());

        // Release protection and enqueue tkt_4 -> loop evicts BOTH tkt_1 and tkt_2, restoring len == 2!
        drop_q.cancel_reservation(&org, &t1);
        drop_q.unpin_reconciling(&org, &t2);
        let shrink = drop_q
            .enqueue(sample_mutation(
                "tkt_4",
                TicketStage::Ready,
                "st-r",
                TicketStage::Backlog,
            ))
            .unwrap();
        assert_eq!(
            shrink
                .evicted
                .iter()
                .map(|m| m.ticket_id.as_str())
                .collect::<Vec<_>>(),
            vec!["tkt_1", "tkt_2"]
        );
        assert_eq!(drop_q.len(), 2);
    }
}
