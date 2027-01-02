//! Bounded retry history for failed dual-stream acknowledgements.

use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

/// Bounded TTL cache for tracking unacknowledged authoritative dual-stream twins that failed
/// transiently, so sequential retries or trailing twins arriving right after a leader drops are
/// not falsely suppressed as stale when a newer turn has already advanced the session watermark.
pub(super) struct FailedTwinCache {
    max_entries: usize,
    ttl: Duration,
    entries: HashMap<String, (Instant, u64)>,
    order: VecDeque<(String, u64)>,
    next_seq: u64,
}

impl FailedTwinCache {
    pub(super) fn new(max_entries: usize, ttl: Duration) -> Self {
        Self {
            max_entries,
            ttl,
            entries: HashMap::with_capacity(max_entries.min(4_096)),
            order: VecDeque::with_capacity(max_entries.min(4_096)),
            next_seq: 0,
        }
    }

    pub(super) fn record(&mut self, key: String, now: Instant) {
        self.evict_expired(now);
        if self.max_entries == 0 {
            return;
        }
        if !self.entries.contains_key(&key) {
            while self.entries.len() >= self.max_entries {
                let Some((oldest_key, oldest_seq)) = self.order.pop_front() else {
                    break;
                };
                if self
                    .entries
                    .get(&oldest_key)
                    .is_some_and(|&(_, cur_seq)| cur_seq == oldest_seq)
                {
                    self.entries.remove(&oldest_key);
                }
            }
        }
        self.next_seq = self.next_seq.saturating_add(1);
        let seq = self.next_seq;
        self.entries.insert(key.clone(), (now, seq));
        self.order.push_back((key, seq));
        if self.order.len() > self.max_entries.saturating_mul(4).max(16) {
            self.order
                .retain(|(k, s)| self.entries.get(k).is_some_and(|&(_, cur)| cur == *s));
        }
    }

    pub(super) fn contains_at(&mut self, key: &str, now: Instant) -> bool {
        self.evict_expired(now);
        self.entries
            .get(key)
            .is_some_and(|&(seen_at, _)| now.saturating_duration_since(seen_at) < self.ttl)
    }

    pub(super) fn remove(&mut self, key: &str) {
        self.entries.remove(key);
    }

    fn evict_expired(&mut self, now: Instant) {
        while let Some((front_key, front_seq)) = self.order.front() {
            match self.entries.get(front_key) {
                Some(&(seen_at, cur_seq)) if cur_seq == *front_seq => {
                    if now.saturating_duration_since(seen_at) < self.ttl {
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
