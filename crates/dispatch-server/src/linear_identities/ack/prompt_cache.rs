//! Per-session prompt watermarks and committed prompts for suppressing stale updates and echoes.

use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};

#[derive(Clone, Copy)]
struct CommittedPrompt {
    prompt_hash: [u8; 32],
    leader_id: u64,
    authoritative_updated_at: Option<DateTime<Utc>>,
    committed_at: Instant,
}

#[derive(Clone, Copy)]
struct SessionPromptState {
    highest_admitted_leader_id: u64,
    highest_authoritative_updated_at: Option<DateTime<Utc>>,
    latest_committed: Option<CommittedPrompt>,
    seen_at: Instant,
    seq: u64,
}

pub(super) fn is_strictly_older_timestamp(
    candidate: Option<DateTime<Utc>>,
    reference: Option<DateTime<Utc>>,
) -> bool {
    matches!((candidate, reference), (Some(c), Some(r)) if c < r)
}

fn max_optional_timestamp(
    a: Option<DateTime<Utc>>,
    b: Option<DateTime<Utc>>,
) -> Option<DateTime<Utc>> {
    match (a, b) {
        (Some(lhs), Some(rhs)) => Some(lhs.max(rhs)),
        (lhs, rhs) => lhs.or(rhs),
    }
}

/// Bounded per-session cache storing:
/// - `highest_admitted_leader_id` (monotonic watermark across admitted prompt leaders, including
///   in-flight or failed turns, so newer turns never collapse onto a superseded in-flight leader
///   or stale committed prompt),
/// - `highest_authoritative_updated_at` (monotonic authoritative server `updatedAt` watermark per
///   session, so delayed out-of-order `agentSessionUpdated` status echoes from older turns cannot
///   double-ack or clobber newer committed state),
/// - `latest_committed` (most recently acknowledged non-superseded prompt hash, suppressing
///   `agentSessionUpdated` echoes while allowing legitimate `A -> B -> A` sequences within TTL).
pub(super) struct LatestSessionPromptCache {
    max_entries: usize,
    ttl: Duration,
    entries: HashMap<String, SessionPromptState>,
    order: VecDeque<(String, u64)>,
    next_seq: u64,
}

impl LatestSessionPromptCache {
    pub(super) fn new(max_entries: usize, ttl: Duration) -> Self {
        Self {
            max_entries,
            ttl,
            entries: HashMap::with_capacity(max_entries.min(4_096)),
            order: VecDeque::with_capacity(max_entries.min(4_096)),
            next_seq: 0,
        }
    }

    pub(super) fn is_stale_update_timestamp(
        &mut self,
        session_key: &str,
        authoritative_updated_at: Option<DateTime<Utc>>,
        now: Instant,
    ) -> bool {
        self.evict_expired(now);
        let Some(candidate_ts) = authoritative_updated_at else {
            return false;
        };
        self.entries
            .get(session_key)
            .filter(|entry| now.saturating_duration_since(entry.seen_at) < self.ttl)
            .and_then(|entry| entry.highest_authoritative_updated_at)
            .is_some_and(|highest_ts| candidate_ts < highest_ts)
    }

    pub(super) fn matches_update_echo(
        &mut self,
        session_key: &str,
        prompt_hash: [u8; 32],
        now: Instant,
    ) -> bool {
        self.evict_expired(now);
        self.entries
            .get(session_key)
            .filter(|entry| now.saturating_duration_since(entry.seen_at) < self.ttl)
            .is_some_and(|entry| {
                entry.latest_committed.is_some_and(|committed| {
                    committed.prompt_hash == prompt_hash
                        && committed.leader_id >= entry.highest_admitted_leader_id
                        && !is_strictly_older_timestamp(
                            committed.authoritative_updated_at,
                            entry.highest_authoritative_updated_at,
                        )
                        && now.saturating_duration_since(committed.committed_at) < self.ttl
                })
            })
    }

    pub(super) fn active_session_watermarks(
        &mut self,
        session_key: &str,
        now: Instant,
    ) -> Option<(u64, Option<DateTime<Utc>>)> {
        self.evict_expired(now);
        self.entries
            .get(session_key)
            .filter(|entry| now.saturating_duration_since(entry.seen_at) < self.ttl)
            .map(|entry| {
                (
                    entry.highest_admitted_leader_id,
                    entry.highest_authoritative_updated_at,
                )
            })
    }

    /// Advances the per-session admitted-leader and authoritative-timestamp watermarks without
    /// rolling back on failure/drop, and clears any superseded `latest_committed` entry so a newly
    /// admitted or failed turn is never falsely suppressed against an older committed prompt.
    pub(super) fn record_admitted(
        &mut self,
        session_key: String,
        leader_id: u64,
        authoritative_updated_at: Option<DateTime<Utc>>,
        now: Instant,
    ) {
        self.evict_expired(now);
        if self.max_entries == 0 {
            return;
        }
        let existing_live = self
            .entries
            .get(&session_key)
            .copied()
            .filter(|entry| now.saturating_duration_since(entry.seen_at) < self.ttl);
        let prev_highest_ts =
            existing_live.and_then(|entry| entry.highest_authoritative_updated_at);
        if is_strictly_older_timestamp(authoritative_updated_at, prev_highest_ts) {
            // An out-of-order older turn arrived after a newer authoritative turn: do not clear
            // or overwrite the newer session watermarks or `latest_committed`.
            return;
        }
        let highest_admitted_leader_id = existing_live.map_or(leader_id, |entry| {
            entry.highest_admitted_leader_id.max(leader_id)
        });
        let highest_authoritative_updated_at =
            max_optional_timestamp(prev_highest_ts, authoritative_updated_at);
        let latest_committed = existing_live
            .and_then(|entry| entry.latest_committed)
            .filter(|committed| {
                now.saturating_duration_since(committed.committed_at) < self.ttl
                    && committed.leader_id >= highest_admitted_leader_id
                    && !is_strictly_older_timestamp(
                        committed.authoritative_updated_at,
                        highest_authoritative_updated_at,
                    )
            });
        self.upsert_entry(
            session_key,
            highest_admitted_leader_id,
            highest_authoritative_updated_at,
            latest_committed,
            now,
        );
    }

    /// Updates `latest_committed` for `session_key` only if this leader has not been superseded by
    /// a newer admitted `leader_id` or newer authoritative `updated_at`, preventing out-of-order
    /// completions from installing stale prompts that could suppress later turns.
    pub(super) fn record_committed(
        &mut self,
        session_key: String,
        prompt_hash: [u8; 32],
        leader_id: u64,
        authoritative_updated_at: Option<DateTime<Utc>>,
        now: Instant,
    ) {
        self.evict_expired(now);
        if self.max_entries == 0 {
            return;
        }
        let existing_live = self
            .entries
            .get(&session_key)
            .copied()
            .filter(|entry| now.saturating_duration_since(entry.seen_at) < self.ttl);
        let prev_highest_ts =
            existing_live.and_then(|entry| entry.highest_authoritative_updated_at);
        if is_strictly_older_timestamp(authoritative_updated_at, prev_highest_ts) {
            return;
        }
        let highest_admitted_leader_id = existing_live.map_or(leader_id, |entry| {
            entry.highest_admitted_leader_id.max(leader_id)
        });
        let highest_authoritative_updated_at =
            max_optional_timestamp(prev_highest_ts, authoritative_updated_at);
        let existing_committed = existing_live
            .and_then(|entry| entry.latest_committed)
            .filter(|committed| {
                now.saturating_duration_since(committed.committed_at) < self.ttl
                    && committed.leader_id >= highest_admitted_leader_id
                    && !is_strictly_older_timestamp(
                        committed.authoritative_updated_at,
                        highest_authoritative_updated_at,
                    )
            });
        let latest_committed = if leader_id >= highest_admitted_leader_id {
            match existing_committed {
                Some(prev)
                    if prev.leader_id > leader_id
                        || is_strictly_older_timestamp(
                            authoritative_updated_at,
                            prev.authoritative_updated_at,
                        ) =>
                {
                    Some(prev)
                }
                _ => Some(CommittedPrompt {
                    prompt_hash,
                    leader_id,
                    authoritative_updated_at,
                    committed_at: now,
                }),
            }
        } else {
            existing_committed
        };
        self.upsert_entry(
            session_key,
            highest_admitted_leader_id,
            highest_authoritative_updated_at,
            latest_committed,
            now,
        );
    }

    fn upsert_entry(
        &mut self,
        session_key: String,
        highest_admitted_leader_id: u64,
        highest_authoritative_updated_at: Option<DateTime<Utc>>,
        latest_committed: Option<CommittedPrompt>,
        now: Instant,
    ) {
        if !self.entries.contains_key(&session_key) {
            while self.entries.len() >= self.max_entries {
                let Some((oldest_key, oldest_seq)) = self.order.pop_front() else {
                    break;
                };
                if self
                    .entries
                    .get(&oldest_key)
                    .is_some_and(|entry| entry.seq == oldest_seq)
                {
                    self.entries.remove(&oldest_key);
                }
            }
        }
        self.next_seq = self.next_seq.saturating_add(1);
        let seq = self.next_seq;
        self.entries.insert(
            session_key.clone(),
            SessionPromptState {
                highest_admitted_leader_id,
                highest_authoritative_updated_at,
                latest_committed,
                seen_at: now,
                seq,
            },
        );
        self.order.push_back((session_key, seq));
        if self.order.len() > self.max_entries.saturating_mul(4).max(16) {
            self.order
                .retain(|(k, s)| self.entries.get(k).is_some_and(|entry| entry.seq == *s));
        }
    }

    fn evict_expired(&mut self, now: Instant) {
        while let Some((front_key, front_seq)) = self.order.front() {
            match self.entries.get(front_key) {
                Some(entry) if entry.seq == *front_seq => {
                    if now.saturating_duration_since(entry.seen_at) < self.ttl {
                        break;
                    }
                    let (expired_key, _) = self.order.pop_front().expect("checked front");
                    self.entries.remove(&expired_key);
                }
                _ => {
                    self.order.pop_front();
                }
            }
        }
    }
}
