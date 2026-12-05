use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

/// Bounded duplicate-event suppression window with both capacity and TTL eviction.
#[derive(Debug, Clone)]
pub struct DedupeCache {
    max_entries: usize,
    ttl: Duration,
    entries: HashMap<String, (Instant, u64)>,
    order: VecDeque<(String, u64)>,
    next_seq: u64,
    suppressed_count: u64,
}

impl DedupeCache {
    pub fn new(max_entries: usize, ttl: Duration) -> Self {
        Self {
            max_entries,
            ttl,
            entries: HashMap::with_capacity(max_entries.min(4096)),
            order: VecDeque::with_capacity(max_entries.min(4096)),
            next_seq: 0,
            suppressed_count: 0,
        }
    }

    /// Records `key` at the current instant. Returns `true` if `key` is new (deliver event),
    /// or `false` if it was already seen within the active dedupe window (suppress duplicate).
    pub fn record(&mut self, key: impl Into<String>) -> bool {
        self.record_at(key, Instant::now())
    }

    /// Records `primary` along with an optional secondary alias key (e.g., an envelope `eventId`).
    /// Returns `false` if either key was already seen within the active window, incrementing
    /// `suppressed_count` at most once per event.
    pub fn record_with_alias(&mut self, primary: impl Into<String>, alias: Option<String>) -> bool {
        self.record_with_alias_at(primary, alias, Instant::now())
    }

    /// Deterministic variant of [`Self::record`] accepting an explicit timestamp.
    pub fn record_at(&mut self, key: impl Into<String>, now: Instant) -> bool {
        self.record_with_alias_at(key, None, now)
    }

    /// Deterministic variant of [`Self::record_with_alias`] accepting an explicit timestamp.
    pub fn record_with_alias_at(
        &mut self,
        primary: impl Into<String>,
        alias: Option<String>,
        now: Instant,
    ) -> bool {
        self.evict_expired(now);

        let primary = primary.into();
        if self.max_entries == 0 {
            return true;
        }

        let alias = alias.filter(|a| !a.is_empty() && a != &primary);
        let primary_seen = self.contains_at(&primary, now);
        let alias_seen = alias.as_deref().is_some_and(|a| self.contains_at(a, now));

        if primary_seen || alias_seen {
            self.suppressed_count = self.suppressed_count.saturating_add(1);
            // Backfill complementary keys without ever evicting `primary` or placing `alias_key`
            // behind `primary` in FIFO eviction order.
            if primary_seen {
                // Move `primary` to the back of the queue before inserting any missing alias so
                // `alias_key` cannot evict `primary`, then re-refresh `primary` last so `primary`
                // stays newer than `alias_key`.
                if self.max_entries >= 2
                    && let Some(alias_key) = alias
                    && !alias_seen
                {
                    self.insert_key(primary.clone(), now);
                    self.insert_key(alias_key, now);
                    self.insert_key(primary, now);
                }
            } else {
                // `alias_seen` matched while `primary` was absent: backfill canonical `primary`
                // (never letting an alias outlive `primary`).
                self.insert_key(primary, now);
            }
            return false;
        }

        if self.max_entries >= 2
            && let Some(alias_key) = alias
        {
            self.insert_key(alias_key, now);
        }
        self.insert_key(primary, now);
        true
    }

    fn insert_key(&mut self, key: String, now: Instant) {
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
                    .is_some_and(|(_, cur_seq)| *cur_seq == oldest_seq)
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
            self.order.retain(|(k, s)| {
                self.entries
                    .get(k)
                    .is_some_and(|(_, cur_seq)| *cur_seq == *s)
            });
        }
    }

    pub fn contains_at(&self, key: &str, now: Instant) -> bool {
        self.entries
            .get(key)
            .is_some_and(|&(seen_at, _)| now.saturating_duration_since(seen_at) < self.ttl)
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub const fn suppressed_count(&self) -> u64 {
        self.suppressed_count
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
                    // Drop stale queue entry superseded by a newer refresh or eviction.
                    self.order.pop_front();
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn suppresses_duplicates_within_ttl_and_allows_after_expiry() {
        let start = Instant::now();
        let mut cache = DedupeCache::new(16, Duration::from_secs(60));

        assert!(cache.record_at("issue:1:2026-01-01T00:00:00Z", start));
        assert!(!cache.record_at(
            "issue:1:2026-01-01T00:00:00Z",
            start + Duration::from_secs(30)
        ));
        assert_eq!(cache.suppressed_count(), 1);

        // After TTL expiry, the same key is accepted again.
        assert!(cache.record_at(
            "issue:1:2026-01-01T00:00:00Z",
            start + Duration::from_secs(61)
        ));
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn enforces_capacity_bound_with_fifo_eviction() {
        let start = Instant::now();
        let mut cache = DedupeCache::new(2, Duration::from_secs(300));

        assert!(cache.record_at("evt-1", start));
        assert!(cache.record_at("evt-2", start + Duration::from_secs(1)));
        assert_eq!(cache.len(), 2);

        // Inserting evt-3 evicts evt-1.
        assert!(cache.record_at("evt-3", start + Duration::from_secs(2)));
        assert_eq!(cache.len(), 2);
        assert!(!cache.contains_at("evt-1", start + Duration::from_secs(2)));
        assert!(cache.contains_at("evt-2", start + Duration::from_secs(2)));
        assert!(cache.contains_at("evt-3", start + Duration::from_secs(2)));
    }

    #[test]
    fn canonical_primary_key_outlives_secondary_alias_under_capacity_pressure() {
        let start = Instant::now();

        // Capacity 1: alias must be skipped so primary is never evicted by its own alias.
        let mut tiny = DedupeCache::new(1, Duration::from_secs(300));
        assert!(tiny.record_with_alias_at("issue:1:t1", Some("event_id:a1".into()), start));
        assert!(tiny.contains_at("issue:1:t1", start));
        assert!(!tiny.contains_at("event_id:a1", start));

        // Capacity 2: inserting another key evicts the alias first, preserving canonical primary.
        let mut pair = DedupeCache::new(2, Duration::from_secs(300));
        assert!(pair.record_with_alias_at("issue:1:t1", Some("event_id:a1".into()), start));
        assert!(pair.record_at("issue:2:t2", start + Duration::from_secs(1)));
        assert!(!pair.contains_at("event_id:a1", start + Duration::from_secs(1)));
        assert!(pair.contains_at("issue:1:t1", start + Duration::from_secs(1)));
        assert!(pair.contains_at("issue:2:t2", start + Duration::from_secs(1)));

        // Regression: `A -> B -> (A, alias)` at capacity 2 (even with identical Instant) must
        // never evict `A` when backfilling `alias`, and a subsequent `C` must evict `alias`
        // while keeping canonical `A`.
        let mut backfill = DedupeCache::new(2, Duration::from_secs(300));
        assert!(backfill.record_at("A", start));
        assert!(backfill.record_at("B", start));
        assert!(!backfill.record_with_alias_at("A", Some("alias_A".into()), start));
        assert!(backfill.contains_at("A", start));
        assert!(backfill.contains_at("alias_A", start));
        assert!(!backfill.contains_at("B", start));
        assert!(backfill.record_at("C", start));
        assert!(backfill.contains_at("A", start));
        assert!(backfill.contains_at("C", start));
        assert!(!backfill.contains_at("alias_A", start));
    }
}
