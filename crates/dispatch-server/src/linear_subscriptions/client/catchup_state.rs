//! Per-resource catch-up floor tracking, clock-skew calibration, and catch-up query dispatch.

use std::time::{Duration, Instant};

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use futures_util::future::BoxFuture;

use crate::linear_subscriptions::catchup::ResourceInstants;
use crate::linear_subscriptions::{
    CatchUpBatchOutcome, LinearHttpClient, LinearSyncError, ResourceKind, ResourceWatermarks,
};

const CLOCK_SKEW_SAFETY_MARGIN: Duration = Duration::from_secs(60);
const UPGRADE_DATE_CALIBRATION_TOLERANCE: Duration = Duration::from_secs(1);

pub(super) type CatchUpFuture = BoxFuture<
    'static,
    (
        u64,
        Instant,
        ResourceWatermarks,
        Result<CatchUpBatchOutcome, LinearSyncError>,
    ),
>;

pub(super) struct InFlightCatchUpBatch {
    pub(super) remaining: usize,
    pub(super) generation: u64,
    pub(super) started_instant: Instant,
    pub(super) succeeded_floor: ResourceWatermarks,
    pub(super) resource_server_times: ResourceWatermarks,
    pub(super) resource_server_instants: ResourceInstants,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FloorSource {
    /// Authoritative timestamp calibrated against the GraphQL HTTP catch-up endpoint's `Date`
    /// header (adjusted for request duration + 1s HTTP `Date` truncation).
    CatchUpServerDate,
    /// Uncalibrated timestamp from the WebSocket upgrade response's `Date` header (which may come
    /// from an edge/proxy clock differing from the GraphQL API server clock).
    UpgradeDate,
    /// Uncalibrated local-clock fallback (`Utc::now() - CLOCK_SKEW_SAFETY_MARGIN`).
    LocalFallback,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct UnseenFloor {
    pub(super) ts: DateTime<Utc>,
    pub(super) source: FloorSource,
    /// Monotonic local instant when this floor boundary was captured, used to project a GraphQL
    /// catch-up `server_ts` back to the pre-outage/pre-subscribe boundary via `server_ts - elapsed`.
    pub(super) captured_at: Instant,
}

#[derive(Debug, Clone, Default)]
pub(super) struct UnseenResourceFloors {
    issues: Option<UnseenFloor>,
    comments: Option<UnseenFloor>,
    projects: Option<UnseenFloor>,
    agent_sessions: Option<UnseenFloor>,
}

impl UnseenResourceFloors {
    pub(super) const fn get(&self, resource: ResourceKind) -> Option<UnseenFloor> {
        match resource {
            ResourceKind::Issue => self.issues,
            ResourceKind::Comment => self.comments,
            ResourceKind::Project => self.projects,
            ResourceKind::AgentSession => self.agent_sessions,
            ResourceKind::AgentActivity | ResourceKind::Unknown => None,
        }
    }

    pub(super) fn set(&mut self, resource: ResourceKind, value: Option<UnseenFloor>) {
        match resource {
            ResourceKind::Issue => self.issues = value,
            ResourceKind::Comment => self.comments = value,
            ResourceKind::Project => self.projects = value,
            ResourceKind::AgentSession => self.agent_sessions = value,
            ResourceKind::AgentActivity | ResourceKind::Unknown => {}
        }
    }
}

pub(super) const CORE_CATCHUP_RESOURCES: &[ResourceKind] = &[
    ResourceKind::Issue,
    ResourceKind::Comment,
    ResourceKind::Project,
];

pub(super) const AGENT_SESSION_CATCHUP_RESOURCES: &[ResourceKind] = &[
    ResourceKind::Issue,
    ResourceKind::Comment,
    ResourceKind::Project,
    ResourceKind::AgentSession,
];

pub(super) fn effective_unseen_floor(
    unseen: UnseenFloor,
    live_min: Option<DateTime<Utc>>,
) -> DateTime<Utc> {
    match unseen.source {
        // Floors calibrated against the GraphQL catch-up endpoint's HTTP `Date` header are
        // authoritative and must not be pulled backward by a stale sibling's watermark.
        FloorSource::CatchUpServerDate => unseen.ts,
        // Uncalibrated floors (WS upgrade `Date` or local fallback) clamp to `live_min` so
        // edge/proxy or host clock skew cannot jump ahead of observed sibling server timestamps,
        // and partial `initial_watermarks` resumes behave consistently regardless of WS headers.
        FloorSource::UpgradeDate | FloorSource::LocalFallback => match live_min {
            Some(sibling) => unseen.ts.min(sibling),
            None => unseen.ts,
        },
    }
}

pub(super) fn record_disconnect_floor(
    pending_catchup: &mut ResourceWatermarks,
    live_watermarks: &ResourceWatermarks,
    unseen_resource_floors: &UnseenResourceFloors,
    tracked_resources: &[ResourceKind],
    target_resources: &[ResourceKind],
) {
    let live_min = live_watermarks
        .select_resources(tracked_resources)
        .overall_min();
    for &resource in target_resources {
        if pending_catchup.get(resource).is_some() {
            continue;
        }
        let floor = if let Some(own) = live_watermarks.get(resource) {
            Some(own)
        } else if let Some(unseen) = unseen_resource_floors.get(resource) {
            Some(effective_unseen_floor(unseen, live_min))
        } else {
            live_min
        };
        pending_catchup.set(resource, floor);
    }
}

pub(super) fn local_skew_safe_floor(now: DateTime<Utc>) -> DateTime<Utc> {
    let margin = ChronoDuration::from_std(CLOCK_SKEW_SAFETY_MARGIN)
        .unwrap_or_else(|_| ChronoDuration::zero());
    now - margin
}

#[allow(clippy::too_many_arguments)]
pub(super) fn apply_catchup_completion(
    pending_catchup: &mut ResourceWatermarks,
    unseen_resource_floors: &mut UnseenResourceFloors,
    live_watermarks: &ResourceWatermarks,
    succeeded_floor: &ResourceWatermarks,
    resource_server_times: &ResourceWatermarks,
    resource_server_instants: &ResourceInstants,
    tracked_resources: &[ResourceKind],
    catchup_overlap: Duration,
    catchup_started_instant: Instant,
) {
    let overlap_chrono =
        ChronoDuration::from_std(catchup_overlap).unwrap_or_else(|_| ChronoDuration::zero());
    let upgrade_tolerance = ChronoDuration::from_std(UPGRADE_DATE_CALIBRATION_TOLERANCE)
        .unwrap_or_else(|_| ChronoDuration::seconds(1));

    for &resource in tracked_resources {
        let Some(queried_floor) = succeeded_floor.get(resource) else {
            continue;
        };
        // Actual `$since` sent on the wire after applying `catchup_overlap`.
        let queried_since = queried_floor - overlap_chrono;

        let existing = unseen_resource_floors.get(resource);
        let server_sample = resource_server_times.get(resource).map(|server_ts| {
            let sample_instant = resource_server_instants
                .get(resource)
                .unwrap_or(catchup_started_instant);
            (server_ts, sample_instant)
        });

        // Calibrate any uncalibrated floor (`LocalFallback` or `UpgradeDate`) by projecting the
        // GraphQL `server_ts` back to `existing.captured_at` using monotonic elapsed time.
        // Because `fetch_resource_pages` already subtracts `request_elapsed + 1s`,
        // `calibrated_floor <= S_0 - 1s`, so comparing the actual queried `$since` against
        // `calibrated_floor + 1s <= S_0` avoids missed-event gaps under zero overlap and skips
        // redundant retries on fast matched clocks. Tradeoff: with `catchup_overlap == 0` and a
        // slow catch-up response (`request_elapsed > ~1s`), `calibrated_floor + 1s` can dip below
        // `queried_since` and trigger at most one conservative retry before promoting to
        // `CatchUpServerDate`.
        let overshoot_calibrated_floor = server_sample.and_then(|(server_ts, sample_instant)| {
            existing.and_then(|e| {
                let elapsed = sample_instant.saturating_duration_since(e.captured_at);
                let elapsed_chrono =
                    ChronoDuration::from_std(elapsed).unwrap_or_else(|_| ChronoDuration::zero());
                let calibrated_floor = server_ts - elapsed_chrono;
                match e.source {
                    FloorSource::LocalFallback => {
                        (queried_since > calibrated_floor).then_some(calibrated_floor)
                    }
                    FloorSource::UpgradeDate => (queried_since
                        > calibrated_floor + upgrade_tolerance)
                        .then_some(calibrated_floor),
                    FloorSource::CatchUpServerDate => None,
                }
            })
        });

        if let Some(calibrated_floor) = overshoot_calibrated_floor {
            if pending_catchup.get(resource) == Some(queried_floor) {
                pending_catchup.set(resource, Some(calibrated_floor));
            }
            if live_watermarks.get(resource).is_some() {
                unseen_resource_floors.set(resource, None);
            } else {
                let captured_at = existing.map_or(catchup_started_instant, |e| e.captured_at);
                unseen_resource_floors.set(
                    resource,
                    Some(UnseenFloor {
                        ts: calibrated_floor,
                        source: FloorSource::CatchUpServerDate,
                        captured_at,
                    }),
                );
            }
            continue;
        }

        if live_watermarks.get(resource).is_some() {
            unseen_resource_floors.set(resource, None);
            if pending_catchup.get(resource) == Some(queried_floor) {
                pending_catchup.set(resource, None);
            }
            continue;
        }

        if pending_catchup.get(resource) == Some(queried_floor) {
            pending_catchup.set(resource, None);
        }

        if let Some((server_ts, sample_instant)) = server_sample {
            let (next_ts, next_captured_at) = match existing {
                Some(e) if e.source == FloorSource::CatchUpServerDate && e.ts >= server_ts => {
                    (e.ts, e.captured_at)
                }
                _ => (server_ts, sample_instant),
            };
            unseen_resource_floors.set(
                resource,
                Some(UnseenFloor {
                    ts: next_ts,
                    source: FloorSource::CatchUpServerDate,
                    captured_at: next_captured_at,
                }),
            );
        }
        // When `server_sample` is `None` (no HTTP `Date` header), leave any existing unseen floor
        // (`CatchUpServerDate`, `UpgradeDate`, or `LocalFallback`) pinned at its original `ts` and
        // `captured_at` so a later dated sweep can still calibrate across the full uncalibrated
        // interval and local host time never overwrites server time.
    }
}

pub(super) fn spawn_catchup_future(
    http_client: &LinearHttpClient,
    generation: u64,
    floor_snapshot: ResourceWatermarks,
    overlap: Duration,
    limit_per_resource: usize,
    max_pages_per_resource: usize,
) -> CatchUpFuture {
    let client = http_client.clone();
    let started_instant = Instant::now();
    let query_windows = floor_snapshot.with_overlap(overlap);
    Box::pin(async move {
        let result = client
            .fetch_catchup_by_resource_partial(
                &query_windows,
                limit_per_resource,
                max_pages_per_resource,
            )
            .await;
        (generation, started_instant, floor_snapshot, result)
    })
}
