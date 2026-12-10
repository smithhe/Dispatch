//! Bounded outage mutation queue (with per-ticket coalescing) and short-lived outbound
//! echo/correlation suppression cache.

use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use dispatch_core::{OrgId, TeamId, TicketId, TicketStage};
use serde::{Deserialize, Serialize};

use super::LinearBidirectionalError;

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
    pub enqueued_at: DateTime<Utc>,
    /// Number of subsequent local transitions coalesced onto this ticket entry.
    pub coalesced_count: u32,
}

/// Bounded FIFO buffer for outbound Linear mutations during outages, coalescing repeated
/// transitions for the same `(org_id, ticket_id)` in place.
#[derive(Debug, Clone)]
pub struct OutageMutationQueue {
    max_entries: usize,
    overflow_policy: OutageOverflowPolicy,
    entries: HashMap<(OrgId, TicketId), BufferedOutboundMutation>,
    order: VecDeque<(OrgId, TicketId)>,
    evicted_count: u64,
}

impl OutageMutationQueue {
    pub fn new(max_entries: usize, overflow_policy: OutageOverflowPolicy) -> Self {
        Self {
            max_entries: max_entries.max(1),
            overflow_policy,
            entries: HashMap::new(),
            order: VecDeque::new(),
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

    /// Buffers `mutation`, coalescing in place if a pending mutation already exists for the same
    /// `(org_id, ticket_id)` while preserving the original `expected_prior_stage` baseline.
    pub fn enqueue(
        &mut self,
        mutation: BufferedOutboundMutation,
    ) -> Result<bool, LinearBidirectionalError> {
        let key = (mutation.org_id.clone(), mutation.ticket_id.clone());
        if let Some(existing) = self.entries.get_mut(&key) {
            existing.team_id = mutation.team_id;
            existing.linear_issue_id = mutation.linear_issue_id;
            existing.target_stage = mutation.target_stage;
            existing.target_linear_state_id = mutation.target_linear_state_id;
            existing.enqueued_at = mutation.enqueued_at;
            existing.coalesced_count = existing.coalesced_count.saturating_add(1);
            // Keep the earliest `expected_prior_stage` so conflict detection compares against
            // Linear's pre-outage state rather than an intermediate local transition.
            if existing.expected_prior_stage.is_none() {
                existing.expected_prior_stage = mutation.expected_prior_stage;
            }
            return Ok(true);
        }

        if self.entries.len() >= self.max_entries {
            match self.overflow_policy {
                OutageOverflowPolicy::RejectNew => {
                    return Err(LinearBidirectionalError::OutageQueueFull {
                        capacity: self.max_entries,
                    });
                }
                OutageOverflowPolicy::DropOldest => {
                    while let Some(oldest_key) = self.order.pop_front() {
                        if self.entries.remove(&oldest_key).is_some() {
                            self.evicted_count = self.evicted_count.saturating_add(1);
                            break;
                        }
                    }
                }
            }
        }

        self.order.push_back(key.clone());
        self.entries.insert(key, mutation);
        Ok(false)
    }

    /// Removes and returns all buffered mutations in FIFO order.
    pub fn drain_all(&mut self) -> Vec<BufferedOutboundMutation> {
        let mut drained = Vec::with_capacity(self.entries.len());
        while let Some(key) = self.order.pop_front() {
            if let Some(mutation) = self.entries.remove(&key) {
                drained.push(mutation);
            }
        }
        drained
    }

    /// Re-inserts un-flushed mutations at the front of the queue (preserving original order)
    /// when a reconnect flush is interrupted by another transport failure.
    pub fn requeue_front(&mut self, remaining: Vec<BufferedOutboundMutation>) {
        for mutation in remaining.into_iter().rev() {
            let key = (mutation.org_id.clone(), mutation.ticket_id.clone());
            if let Some(newer) = self.entries.get_mut(&key) {
                // A newer local mutation arrived while we were flushing; preserve the earlier
                // pre-outage baseline on the newer entry.
                if mutation.expected_prior_stage.is_some() {
                    newer.expected_prior_stage = mutation.expected_prior_stage;
                }
                continue;
            }
            self.order.push_front(key.clone());
            self.entries.insert(key, mutation);
        }
    }

    /// Looks up a buffered entry matching `linear_issue_id` without removing it.
    pub fn find_by_linear_issue_id(
        &self,
        linear_issue_id: &str,
    ) -> Option<&BufferedOutboundMutation> {
        self.entries
            .values()
            .find(|v| v.linear_issue_id == linear_issue_id)
    }

    /// Drops any buffered entry matching `linear_issue_id` (used when an external edit wins during
    /// reconciliation).
    pub fn remove_by_linear_issue_id(
        &mut self,
        linear_issue_id: &str,
    ) -> Option<BufferedOutboundMutation> {
        let found_key = self
            .entries
            .iter()
            .find(|(_, v)| v.linear_issue_id == linear_issue_id)
            .map(|(k, _)| k.clone())?;
        self.entries.remove(&found_key)
    }
}

/// Outcome of checking an inbound Linear state update against [`EchoSuppressionCache`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EchoMatchResult {
    /// Matches a recent Dispatch outbound write and should be suppressed as an echo.
    Echo,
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

/// Bounded TTL cache of Dispatch's own outbound Linear writes used to suppress subscription
/// echoes without misclassifying subsequent external edits.
#[derive(Debug, Clone)]
pub struct EchoSuppressionCache {
    max_entries: usize,
    ttl: Duration,
    by_issue: HashMap<String, EchoMarker>,
    order: VecDeque<(String, u64)>,
    next_seq: u64,
}

impl EchoSuppressionCache {
    pub fn new(max_entries: usize, ttl: Duration) -> Self {
        Self {
            max_entries: max_entries.max(1),
            ttl,
            by_issue: HashMap::new(),
            order: VecDeque::new(),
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
        if !self.by_issue.contains_key(&issue_id) {
            while self.by_issue.len() >= self.max_entries {
                let Some((oldest_issue, oldest_seq)) = self.order.pop_front() else {
                    break;
                };
                if self
                    .by_issue
                    .get(&oldest_issue)
                    .is_some_and(|m| m.seq == oldest_seq)
                {
                    self.by_issue.remove(&oldest_issue);
                }
            }
        }

        self.next_seq = self.next_seq.saturating_add(1);
        let seq = self.next_seq;
        self.by_issue.insert(
            issue_id.clone(),
            EchoMarker {
                target_linear_state_id: target_linear_state_id.into(),
                server_updated_at: None,
                recorded_at: now,
                seq,
            },
        );
        self.order.push_back((issue_id, seq));
        if self.order.len() > self.max_entries.saturating_mul(4).max(16) {
            self.order
                .retain(|(issue, s)| self.by_issue.get(issue).is_some_and(|m| m.seq == *s));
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
        if let Some(marker) = self.by_issue.get_mut(linear_issue_id)
            && marker.seq == seq
        {
            marker.server_updated_at = server_updated_at;
        }
    }

    /// Removes a pending marker when the outbound `issueUpdate` RPC failed.
    pub fn cancel(&mut self, linear_issue_id: &str, seq: u64) {
        if self
            .by_issue
            .get(linear_issue_id)
            .is_some_and(|marker| marker.seq == seq)
        {
            self.by_issue.remove(linear_issue_id);
        }
    }

    /// Explicitly invalidates any cached echo marker for `linear_issue_id` (e.g. after observing an
    /// external Linear edit to a different state).
    pub fn invalidate(&mut self, linear_issue_id: &str) {
        self.by_issue.remove(linear_issue_id);
    }

    /// Checks whether an inbound issue state event matches a recent Dispatch outbound write.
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
        let Some(marker) = self.by_issue.get(linear_issue_id) else {
            return EchoMatchResult::External;
        };
        if now.saturating_duration_since(marker.recorded_at) >= self.ttl {
            self.by_issue.remove(linear_issue_id);
            return EchoMatchResult::External;
        }
        if marker.target_linear_state_id != observed_state_id {
            return EchoMatchResult::External;
        }
        if let Some(expected_ts) = marker.server_updated_at
            && has_server_timestamp
            && event_updated_at > expected_ts
        {
            // A strictly newer server timestamp means a subsequent edit occurred after our write.
            return EchoMatchResult::External;
        }
        EchoMatchResult::Echo
    }

    pub fn len(&self) -> usize {
        self.by_issue.len()
    }

    pub fn is_empty(&self) -> bool {
        self.by_issue.is_empty()
    }

    fn evict_expired(&mut self, now: Instant) {
        while let Some((front_issue, front_seq)) = self.order.front() {
            match self.by_issue.get(front_issue) {
                Some(marker) if marker.seq == *front_seq => {
                    if now.saturating_duration_since(marker.recorded_at) < self.ttl {
                        break;
                    }
                    let (expired, _) = self.order.pop_front().expect("checked front");
                    self.by_issue.remove(&expired);
                }
                _ => {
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
        );
        // Second transition on same ticket coalesces and keeps original expected_prior_stage (Ready).
        assert!(
            queue
                .enqueue(sample_mutation(
                    "tkt_1",
                    TicketStage::InReview,
                    "st-ir",
                    TicketStage::InProgress
                ))
                .unwrap()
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

        // DropOldest evicts oldest entry when full.
        let mut drop_q = OutageMutationQueue::new(1, OutageOverflowPolicy::DropOldest);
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
                TicketStage::InProgress,
                "st-ip",
                TicketStage::Ready,
            ))
            .unwrap();
        assert_eq!(drop_q.evicted_count(), 1);
        let items = drop_q.drain_all();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].ticket_id.as_str(), "tkt_2");
    }

    #[test]
    fn echo_cache_matches_own_writes_and_rejects_expired_or_newer_edits() {
        let start = Instant::now();
        let t1 = DateTime::parse_from_rfc3339("2026-06-01T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let t2 = DateTime::parse_from_rfc3339("2026-06-01T10:00:05Z")
            .unwrap()
            .with_timezone(&Utc);

        let mut cache = EchoSuppressionCache::new(16, Duration::from_secs(30));
        let seq = cache.record_pending_at("iss-1", "st-in-progress", start);

        // In-flight echo (before confirm) matches target state.
        assert_eq!(
            cache.check_echo_at(
                "iss-1",
                "st-in-progress",
                t1,
                true,
                start + Duration::from_secs(1)
            ),
            EchoMatchResult::Echo
        );
        // Different state does not match.
        assert_eq!(
            cache.check_echo_at(
                "iss-1",
                "st-ready",
                t1,
                true,
                start + Duration::from_secs(1)
            ),
            EchoMatchResult::External
        );

        cache.confirm("iss-1", seq, Some(t1));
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
        // Strictly newer server timestamp is not suppressed.
        assert_eq!(
            cache.check_echo_at(
                "iss-1",
                "st-in-progress",
                t2,
                true,
                start + Duration::from_secs(2)
            ),
            EchoMatchResult::External
        );
        // Expired marker is not suppressed.
        assert_eq!(
            cache.check_echo_at(
                "iss-1",
                "st-in-progress",
                t1,
                true,
                start + Duration::from_secs(31)
            ),
            EchoMatchResult::External
        );
    }
}
