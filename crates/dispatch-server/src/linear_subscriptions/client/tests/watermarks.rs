//! Unit tests for unseen-resource floor provenance and clock-skew calibration.

use std::time::{Duration, Instant};

use chrono::{DateTime, Duration as ChronoDuration, Utc};

use crate::linear_subscriptions::catchup::ResourceInstants;
use crate::linear_subscriptions::{ResourceKind, ResourceWatermarks};

use super::super::catchup_state::{
    CORE_CATCHUP_RESOURCES, FloorSource, UnseenFloor, UnseenResourceFloors,
    apply_catchup_completion, effective_unseen_floor,
};

#[test]
fn unseen_floor_provenance_handles_overshoot_missing_date_and_sibling_isolation() {
    let server_t0 = DateTime::parse_from_rfc3339("2026-06-01T10:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let server_t_plus_40s = server_t0 + ChronoDuration::seconds(40);
    let server_t_plus_600s = server_t0 + ChronoDuration::seconds(600);
    let server_t1 = DateTime::parse_from_rfc3339("2026-06-01T10:05:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let stale_sibling = DateTime::parse_from_rfc3339("2026-06-01T08:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let fast_host_floor = DateTime::parse_from_rfc3339("2026-06-01T10:04:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let t0 = Instant::now();
    let t_after_40s = t0 + Duration::from_secs(40);
    let t_after_600s = t0 + Duration::from_secs(600);

    // 1a. Overshot LocalFallback floor projects server_ts back by monotonic elapsed time
    //     (`server_t0 + 40s - 40s = server_t0`), rewinding to pre-outage time rather than
    //     reconnect time, and clears cleanly on the calibrated retry.
    let mut unseen = UnseenResourceFloors::default();
    unseen.set(
        ResourceKind::Issue,
        Some(UnseenFloor {
            ts: fast_host_floor,
            source: FloorSource::LocalFallback,
            captured_at: t0,
        }),
    );
    let mut pending = ResourceWatermarks {
        issues: Some(fast_host_floor),
        ..Default::default()
    };
    let live = ResourceWatermarks::default();
    let succeeded = pending.clone();
    let server_times = ResourceWatermarks {
        issues: Some(server_t_plus_40s),
        ..Default::default()
    };
    let server_instants = ResourceInstants {
        issues: Some(t_after_40s),
        ..Default::default()
    };

    apply_catchup_completion(
        &mut pending,
        &mut unseen,
        &live,
        &succeeded,
        &server_times,
        &server_instants,
        CORE_CATCHUP_RESOURCES,
        Duration::ZERO,
        t_after_40s,
    );
    assert_eq!(pending.issues, Some(server_t0));
    assert_eq!(
        unseen.get(ResourceKind::Issue),
        Some(UnseenFloor {
            ts: server_t0,
            source: FloorSource::CatchUpServerDate,
            captured_at: t0,
        })
    );

    // Calibrated retry from server_t0 clears pending_catchup and advances unseen floor to
    // server_t_plus_40s.
    let calibrated_succeeded = pending.clone();
    apply_catchup_completion(
        &mut pending,
        &mut unseen,
        &live,
        &calibrated_succeeded,
        &server_times,
        &server_instants,
        CORE_CATCHUP_RESOURCES,
        Duration::ZERO,
        t_after_40s,
    );
    assert_eq!(pending.issues, None);
    assert_eq!(
        unseen.get(ResourceKind::Issue),
        Some(UnseenFloor {
            ts: server_t_plus_40s,
            source: FloorSource::CatchUpServerDate,
            captured_at: t_after_40s,
        })
    );

    // 1b. Even when elapsed session/outage time exceeds `host_skew - 60s` so
    //     `queried_floor (10:04:00) <= server_ts (10:10:00)`, projecting back by `elapsed`
    //     (600s) yields `calibrated_floor = 10:00:00 < 10:04:00` and still triggers a
    //     calibrated pre-outage retry (even if a live event arrived during sweep #1).
    let mut long_unseen = UnseenResourceFloors::default();
    long_unseen.set(
        ResourceKind::Issue,
        Some(UnseenFloor {
            ts: fast_host_floor,
            source: FloorSource::LocalFallback,
            captured_at: t0,
        }),
    );
    let mut long_pending = ResourceWatermarks {
        issues: Some(fast_host_floor),
        ..Default::default()
    };
    let live_during_sweep = ResourceWatermarks {
        issues: Some(server_t_plus_600s),
        ..Default::default()
    };
    apply_catchup_completion(
        &mut long_pending,
        &mut long_unseen,
        &live_during_sweep,
        &ResourceWatermarks {
            issues: Some(fast_host_floor),
            ..Default::default()
        },
        &ResourceWatermarks {
            issues: Some(server_t_plus_600s),
            ..Default::default()
        },
        &ResourceInstants {
            issues: Some(t_after_600s),
            ..Default::default()
        },
        CORE_CATCHUP_RESOURCES,
        Duration::ZERO,
        t_after_600s,
    );
    assert_eq!(long_pending.issues, Some(server_t0));
    assert_eq!(long_unseen.get(ResourceKind::Issue), None);

    // 2a. When a subsequent sweep omits HTTP Date (None), an existing CatchUpServerDate floor
    //     is NOT overwritten by a fast local host clock.
    pending.issues = Some(server_t_plus_40s);
    let no_date = ResourceWatermarks::default();
    let no_instants = ResourceInstants::default();
    apply_catchup_completion(
        &mut pending,
        &mut unseen,
        &live,
        &ResourceWatermarks {
            issues: Some(server_t_plus_40s),
            ..Default::default()
        },
        &no_date,
        &no_instants,
        CORE_CATCHUP_RESOURCES,
        Duration::ZERO,
        t_after_600s,
    );
    assert_eq!(pending.issues, None);
    assert_eq!(
        unseen.get(ResourceKind::Issue),
        Some(UnseenFloor {
            ts: server_t_plus_40s,
            source: FloorSource::CatchUpServerDate,
            captured_at: t_after_40s,
        })
    );

    // 2b. When an undated sweep runs against a LocalFallback floor, both `ts` and the original
    //     pre-outage `captured_at` remain pinned so a later dated sweep still rewinds across
    //     the entire uncalibrated interval back to `t0`.
    let mut undated_unseen = UnseenResourceFloors::default();
    undated_unseen.set(
        ResourceKind::Issue,
        Some(UnseenFloor {
            ts: fast_host_floor,
            source: FloorSource::LocalFallback,
            captured_at: t0,
        }),
    );
    let mut undated_pending = ResourceWatermarks {
        issues: Some(fast_host_floor),
        ..Default::default()
    };
    apply_catchup_completion(
        &mut undated_pending,
        &mut undated_unseen,
        &live,
        &ResourceWatermarks {
            issues: Some(fast_host_floor),
            ..Default::default()
        },
        &no_date,
        &no_instants,
        CORE_CATCHUP_RESOURCES,
        Duration::ZERO,
        t_after_40s,
    );
    assert_eq!(undated_pending.issues, None);
    assert_eq!(
        undated_unseen.get(ResourceKind::Issue),
        Some(UnseenFloor {
            ts: fast_host_floor,
            source: FloorSource::LocalFallback,
            captured_at: t0,
        })
    );
    // Subsequent dated sweep at t0 + 600s still projects back to t0 (server_t0), not t0 + 40s.
    undated_pending.issues = Some(fast_host_floor);
    apply_catchup_completion(
        &mut undated_pending,
        &mut undated_unseen,
        &live,
        &ResourceWatermarks {
            issues: Some(fast_host_floor),
            ..Default::default()
        },
        &ResourceWatermarks {
            issues: Some(server_t_plus_600s),
            ..Default::default()
        },
        &ResourceInstants {
            issues: Some(t_after_600s),
            ..Default::default()
        },
        CORE_CATCHUP_RESOURCES,
        Duration::ZERO,
        t_after_600s,
    );
    assert_eq!(undated_pending.issues, Some(server_t0));

    // 3. UpgradeDate vs CatchUpServerDate (comparing actual queried `since = floor - overlap`
    //    against `calibrated_floor + 1s`):
    //    - With `catchup_overlap = 0`, a +2s WS proxy clock skew (`queried_floor = 10:00:01Z`,
    //      `calibrated_floor = 09:59:59.030Z`, `calibrated_floor + 1s = 10:00:00.030Z`) MUST
    //      detect overshoot and rewind to `calibrated_floor` so events at `10:00:00.500Z` are
    //      never skipped.
    let proxy_skew_floor = server_t0 + ChronoDuration::seconds(1);
    let calibrated_just_before = server_t0 - ChronoDuration::milliseconds(970);
    let server_ts_skew = calibrated_just_before + ChronoDuration::seconds(40);
    let mut proxy_unseen = UnseenResourceFloors::default();
    proxy_unseen.set(
        ResourceKind::Comment,
        Some(UnseenFloor {
            ts: proxy_skew_floor,
            source: FloorSource::UpgradeDate,
            captured_at: t0,
        }),
    );
    let mut proxy_pending = ResourceWatermarks {
        comments: Some(proxy_skew_floor),
        ..Default::default()
    };
    apply_catchup_completion(
        &mut proxy_pending,
        &mut proxy_unseen,
        &live,
        &ResourceWatermarks {
            comments: Some(proxy_skew_floor),
            ..Default::default()
        },
        &ResourceWatermarks {
            comments: Some(server_ts_skew),
            ..Default::default()
        },
        &ResourceInstants {
            comments: Some(t_after_40s),
            ..Default::default()
        },
        CORE_CATCHUP_RESOURCES,
        Duration::ZERO,
        t_after_40s,
    );
    assert_eq!(proxy_pending.comments, Some(calibrated_just_before));
    assert_eq!(
        proxy_unseen.get(ResourceKind::Comment),
        Some(UnseenFloor {
            ts: calibrated_just_before,
            source: FloorSource::CatchUpServerDate,
            captured_at: t0,
        })
    );

    //    - With default 5s `catchup_overlap`, the same +2s proxy skew already queried
    //      `since = 09:59:56Z <= calibrated_floor + 1s`, so no redundant retry is needed and
    //      it promotes directly to CatchUpServerDate.
    let mut overlap_unseen = UnseenResourceFloors::default();
    overlap_unseen.set(
        ResourceKind::Comment,
        Some(UnseenFloor {
            ts: proxy_skew_floor,
            source: FloorSource::UpgradeDate,
            captured_at: t0,
        }),
    );
    let mut overlap_pending = ResourceWatermarks {
        comments: Some(proxy_skew_floor),
        ..Default::default()
    };
    apply_catchup_completion(
        &mut overlap_pending,
        &mut overlap_unseen,
        &live,
        &ResourceWatermarks {
            comments: Some(proxy_skew_floor),
            ..Default::default()
        },
        &ResourceWatermarks {
            comments: Some(server_ts_skew),
            ..Default::default()
        },
        &ResourceInstants {
            comments: Some(t_after_40s),
            ..Default::default()
        },
        CORE_CATCHUP_RESOURCES,
        Duration::from_secs(5),
        t_after_40s,
    );
    assert_eq!(overlap_pending.comments, None);
    assert_eq!(
        overlap_unseen.get(ResourceKind::Comment),
        Some(UnseenFloor {
            ts: server_ts_skew,
            source: FloorSource::CatchUpServerDate,
            captured_at: t_after_40s,
        })
    );

    //    - A matched WS upgrade Date (within 1s truncation tolerance, `queried_floor = S_0 - 1s`,
    //      `calibrated_floor = S_0 - 2s`, `calibrated_floor + 1s = S_0 - 1s`) does NOT trigger
    //      a redundant retry even with `catchup_overlap = 0`, and promotes cleanly.
    let matched_upgrade_floor = server_t0 + ChronoDuration::seconds(1);
    let mut matched_unseen = UnseenResourceFloors::default();
    matched_unseen.set(
        ResourceKind::Project,
        Some(UnseenFloor {
            ts: matched_upgrade_floor,
            source: FloorSource::UpgradeDate,
            captured_at: t0,
        }),
    );
    let mut matched_pending = ResourceWatermarks {
        projects: Some(matched_upgrade_floor),
        ..Default::default()
    };
    apply_catchup_completion(
        &mut matched_pending,
        &mut matched_unseen,
        &live,
        &ResourceWatermarks {
            projects: Some(matched_upgrade_floor),
            ..Default::default()
        },
        &ResourceWatermarks {
            projects: Some(server_t_plus_40s),
            ..Default::default()
        },
        &ResourceInstants {
            projects: Some(t_after_40s),
            ..Default::default()
        },
        CORE_CATCHUP_RESOURCES,
        Duration::ZERO,
        t_after_40s,
    );
    assert_eq!(matched_pending.projects, None);
    assert_eq!(
        matched_unseen.get(ResourceKind::Project),
        Some(UnseenFloor {
            ts: server_t_plus_40s,
            source: FloorSource::CatchUpServerDate,
            captured_at: t_after_40s,
        })
    );

    // 4. Sibling isolation: CatchUpServerDate is NOT pulled backward by a stale sibling's
    //    watermark, whereas both uncalibrated UpgradeDate and LocalFallback clamp to live_min.
    assert_eq!(
        effective_unseen_floor(
            UnseenFloor {
                ts: server_t1,
                source: FloorSource::CatchUpServerDate,
                captured_at: t0,
            },
            Some(stale_sibling)
        ),
        server_t1
    );
    assert_eq!(
        effective_unseen_floor(
            UnseenFloor {
                ts: server_t1,
                source: FloorSource::UpgradeDate,
                captured_at: t0,
            },
            Some(stale_sibling)
        ),
        stale_sibling
    );
    assert_eq!(
        effective_unseen_floor(
            UnseenFloor {
                ts: fast_host_floor,
                source: FloorSource::LocalFallback,
                captured_at: t0,
            },
            Some(stale_sibling)
        ),
        stale_sibling
    );
}
