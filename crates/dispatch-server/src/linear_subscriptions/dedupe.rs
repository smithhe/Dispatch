use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

/// Bounded duplicate-event suppression window with both capacity and TTL eviction.
#[derive(Debug, Clone)]
pub struct DedupeCache {
    max_entries: usize,
    ttl: Duration,
    entries: HashMap<String, Instant>,
    order: VecDeque<(String, Instant)>,
    suppressed_count: u64,
}

impl DedupeCache {
    pub fn new(max_entries: usize, ttl: Duration) -> Self {
        Self {
            max_entries,
            ttl,
            entries: HashMap::with_capacity(max_entries.min(4096)),
            order: VecDeque::with_capacity(max_entries.min(4096)),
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
            // Backfill complementary keys while ensuring `primary` always outlives `alias_key`.
            if self.max_entries >= 2
                && let Some(alias_key) = alias
                && !alias_seen
            {
                self.insert_key(alias_key, now);
            }
            if !primary_seen {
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
        while self.entries.len() >= self.max_entries {
            let Some((oldest_key, oldest_at)) = self.order.pop_front() else {
                break;
            };
            if self.entries.get(&oldest_key) == Some(&oldest_at) {
                self.entries.remove(&oldest_key);
            }
        }

        self.entries.insert(key.clone(), now);
        self.order.push_back((key, now));
    }

    pub fn contains_at(&self, key: &str, now: Instant) -> bool {
        self.entries
            .get(key)
            .is_some_and(|&seen_at| now.saturating_duration_since(seen_at) < self.ttl)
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
        while let Some((_front_key, front_at)) = self.order.front() {
            if now.saturating_duration_since(*front_at) < self.ttl {
                break;
            }
            let (expired_key, expired_at) = self.order.pop_front().expect("checked front");
            if self.entries.get(&expired_key) == Some(&expired_at) {
                self.entries.remove(&expired_key);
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
    }
}
