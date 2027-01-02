//! Event action classification, staleness checks, and issue watermarks.

use std::collections::HashMap;

use chrono::{DateTime, Utc};

use crate::linear_subscriptions::NormalizedLinearEvent;
use crate::linear_sync::graphql::LinearGraphqlClient;
use crate::linear_sync::store::SyncStore;

use super::types::LinearSyncEngine;

impl<G, S> LinearSyncEngine<G, S>
where
    G: LinearGraphqlClient,
    S: SyncStore,
{
    pub(crate) fn is_event_stale(&self, event: &NormalizedLinearEvent) -> bool {
        self.is_timestamp_stale(
            &event.entity_id,
            event.updated_at,
            has_authoritative_update_timestamp(event),
        )
    }

    pub(crate) fn is_timestamp_stale(
        &self,
        linear_issue_id: &str,
        ts: DateTime<Utc>,
        has_authoritative_ts: bool,
    ) -> bool {
        if !has_authoritative_ts {
            return false;
        }
        let state = self.state.lock().expect("lock sync state");
        state
            .last_applied_updated_at
            .get(linear_issue_id)
            .is_some_and(|&last| ts < last)
            || state
                .pending_local_repairs
                .get(linear_issue_id)
                .and_then(|r| r.pushed_updated_at)
                .is_some_and(|pushed_ts| ts < pushed_ts)
            || state
                .echo_cache
                .is_older_than_confirmed(linear_issue_id, ts)
    }

    pub(crate) async fn commit_issue_watermark_ts(
        &self,
        ts: DateTime<Utc>,
        has_authoritative_ts: bool,
    ) {
        if !has_authoritative_ts {
            return;
        }
        {
            let mut state = self.state.lock().expect("lock sync state");
            advance_watermark(&mut state.last_issue_watermark, ts);
        }
        let _ = self.store.save_issue_watermark(ts).await;
    }
}

pub(crate) fn is_create_action(action: &str) -> bool {
    crate::linear_subscriptions::is_create_action(action.trim())
}

pub(crate) fn is_delete_action(action: &str) -> bool {
    let trimmed = action.trim();
    trimmed.eq_ignore_ascii_case("delete")
        || trimmed.eq_ignore_ascii_case("deleted")
        || trimmed.eq_ignore_ascii_case("remove")
        || trimmed.eq_ignore_ascii_case("removed")
}

/// Returns `true` only when `event.updated_at` is an authoritative server modification timestamp
/// for this action (never treating `createdAt`-fallback `update` payloads as authoritative).
pub(crate) fn has_authoritative_update_timestamp(event: &NormalizedLinearEvent) -> bool {
    event.has_server_timestamp && (event.has_updated_at || is_create_action(&event.action))
}

pub(crate) fn advance_watermark(slot: &mut Option<DateTime<Utc>>, ts: DateTime<Utc>) {
    *slot = Some(match *slot {
        Some(existing) if existing > ts => existing,
        _ => ts,
    });
}

pub(crate) fn record_applied_timestamp(
    map: &mut HashMap<String, DateTime<Utc>>,
    linear_issue_id: &str,
    ts: DateTime<Utc>,
    max_entries: usize,
) {
    let cap = max_entries.max(256);
    if !map.contains_key(linear_issue_id)
        && map.len() >= cap
        && let Some(oldest_key) = map.iter().min_by_key(|(_, v)| **v).map(|(k, _)| k.clone())
    {
        map.remove(&oldest_key);
    }
    let entry = map.entry(linear_issue_id.to_string()).or_insert(ts);
    if ts > *entry {
        *entry = ts;
    }
}
