//! Adaptive conditional-GET GitHub poller, tracked PR registry, and on-demand refresh handle.

use std::collections::hash_map::RandomState;
use std::collections::{BTreeMap, VecDeque};
use std::hash::{BuildHasher, Hasher};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use dispatch_core::{PullRequestRef, ReviewGate};
use tokio::sync::{Mutex, Notify, mpsc, watch};
use tracing::{debug, info, warn};

use super::GitHubPollerError;
use super::client::{
    ConditionalFetch, GitHubConditionalClient, PaginatedConditionalFetch, PullRequestEtagCache,
};
use super::config::GitHubPollerConfig;
use super::http_utils::{compute_rate_limit_backoff, requires_proactive_backoff};
use super::state::{
    MetadataReconcileOutcome, PullRequestTrackerState, reconcile_check_runs,
    reconcile_pull_request_metadata, reconcile_reviews,
};
use super::store::ReviewGateStore;
use super::types::{PullRequestEvent, RateLimitBackoff, RateLimitInfo, TrackedPullRequest};

const DEFAULT_EVENT_CHANNEL_CAPACITY: usize = 1024;

/// Summary returned by a single synchronous [`GitHubPoller::poll_once`] sweep.
#[derive(Debug, Default)]
pub struct PollCycleOutcome {
    /// Pull requests polled during this sweep.
    pub polled_prs: Vec<PullRequestRef>,
    /// Ordered events committed and emitted during this sweep.
    pub events: Vec<PullRequestEvent>,
    /// Per-PR non-fatal errors encountered during this sweep.
    pub errors: Vec<(PullRequestRef, GitHubPollerError)>,
    /// If a primary or secondary rate limit is active, the earliest UTC time to resume polling.
    pub deferred_until: Option<DateTime<Utc>>,
    /// Most recently observed GitHub rate-limit headers.
    pub last_rate_limit: Option<RateLimitInfo>,
}

struct PollerSharedState {
    next_registration_id: u64,
    tracked: BTreeMap<PullRequestRef, PullRequestTrackerState>,
    pr_locks: BTreeMap<PullRequestRef, Arc<Mutex<()>>>,
    priority_queue: VecDeque<PullRequestRef>,
    rate_limit_backoff: Option<RateLimitBackoff>,
    last_rate_limit: Option<RateLimitInfo>,
    consecutive_idle_cycles: u32,
    entropy: u64,
}

impl PollerSharedState {
    fn new() -> Self {
        let state = RandomState::new();
        let mut hasher = state.build_hasher();
        hasher.write_u64(0x9e37_79b9_7f4a_7c15);
        Self {
            next_registration_id: 1,
            tracked: BTreeMap::new(),
            pr_locks: BTreeMap::new(),
            priority_queue: VecDeque::new(),
            rate_limit_backoff: None,
            last_rate_limit: None,
            consecutive_idle_cycles: 0,
            entropy: hasher.finish(),
        }
    }

    fn alloc_registration_id(&mut self) -> u64 {
        let id = self.next_registration_id;
        self.next_registration_id = self.next_registration_id.saturating_add(1);
        id
    }

    fn pr_lock(&mut self, pr: &PullRequestRef) -> Arc<Mutex<()>> {
        self.pr_locks
            .entry(pr.clone())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    fn enqueue_priority(&mut self, pr: PullRequestRef) {
        if !self.priority_queue.contains(&pr) {
            self.priority_queue.push_back(pr);
        }
    }

    fn active_backoff(&mut self, now: DateTime<Utc>) -> Option<RateLimitBackoff> {
        match &self.rate_limit_backoff {
            Some(backoff) if backoff.next_allowed_at > now => Some(backoff.clone()),
            Some(_) => {
                self.rate_limit_backoff = None;
                None
            }
            None => None,
        }
    }

    fn record_backoff(&mut self, backoff: RateLimitBackoff) {
        let should_replace = self
            .rate_limit_backoff
            .as_ref()
            .is_none_or(|existing| backoff.next_allowed_at >= existing.next_allowed_at);
        if should_replace {
            self.rate_limit_backoff = Some(backoff);
        }
    }

    fn next_unit_f64(&mut self) -> f64 {
        self.entropy = self.entropy.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.entropy;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^= z >> 31;
        ((z >> 11) as f64) / ((1_u64 << 53) as f64)
    }
}

/// Cloneable control handle for registering PRs, triggering immediate refreshes, and shutting
/// down a running [`GitHubPoller`].
#[derive(Clone)]
pub struct GitHubPollerHandle {
    shared: Arc<Mutex<PollerSharedState>>,
    /// Short-lived lock synchronizing registration mutations against store-reconcile+commit
    /// sections (never held across HTTP I/O; strict lock order: `pr_lock -> registration_lock -> shared`).
    registration_lock: Arc<Mutex<()>>,
    wake: Arc<Notify>,
    shutdown_tx: watch::Sender<bool>,
}

impl std::fmt::Debug for GitHubPollerHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GitHubPollerHandle").finish_non_exhaustive()
    }
}

impl GitHubPollerHandle {
    /// Registers (or updates) an open pull request for active polling and immediately wakes the
    /// poller loop. Returns `true` when this PR was newly added.
    pub async fn track_pr(&self, tracked: TrackedPullRequest) -> bool {
        let pr = tracked.pr.clone();
        let inserted = {
            let _reg_guard = self.registration_lock.lock().await;
            let mut guard = self.shared.lock().await;
            let is_new = match guard
                .tracked
                .get(&pr)
                .map(|e| e.tracked.org_id == tracked.org_id)
            {
                Some(true) => {
                    if let Some(existing) = guard.tracked.get_mut(&pr) {
                        existing.update_registration(tracked);
                    }
                    false
                }
                Some(false) => {
                    let reg_id = guard.alloc_registration_id();
                    guard
                        .tracked
                        .insert(pr.clone(), PullRequestTrackerState::new(reg_id, tracked));
                    false
                }
                None => {
                    let reg_id = guard.alloc_registration_id();
                    guard
                        .tracked
                        .insert(pr.clone(), PullRequestTrackerState::new(reg_id, tracked));
                    true
                }
            };
            guard.consecutive_idle_cycles = 0;
            guard.enqueue_priority(pr);
            is_new
        };
        self.wake.notify_one();
        inserted
    }

    /// Stops tracking `pr` and drops all committed conditional-GET ETags for it.
    pub async fn untrack_pr(&self, pr: &PullRequestRef) -> bool {
        let _reg_guard = self.registration_lock.lock().await;
        let mut guard = self.shared.lock().await;
        guard.priority_queue.retain(|queued| queued != pr);
        let removed = guard.tracked.remove(pr).is_some();
        if removed
            && guard
                .pr_locks
                .get(pr)
                .is_some_and(|lock| Arc::strong_count(lock) == 1)
        {
            guard.pr_locks.remove(pr);
        }
        removed
    }

    /// Requests an immediate out-of-band refresh for a tracked pull request without waiting for
    /// the next scheduled polling tick. Returns `false` if `pr` is not currently tracked.
    pub async fn trigger_refresh(&self, pr: PullRequestRef) -> bool {
        let enqueued = {
            let mut guard = self.shared.lock().await;
            if !guard.tracked.contains_key(&pr) {
                return false;
            }
            guard.consecutive_idle_cycles = 0;
            guard.enqueue_priority(pr);
            true
        };
        self.wake.notify_one();
        enqueued
    }

    /// Returns a sorted list of all currently tracked pull requests.
    pub async fn tracked_prs(&self) -> Vec<PullRequestRef> {
        let guard = self.shared.lock().await;
        guard.tracked.keys().cloned().collect()
    }

    /// Returns a snapshot of the committed conditional-GET ETags for `pr`, if tracked.
    pub async fn cached_etag_snapshot(&self, pr: &PullRequestRef) -> Option<PullRequestEtagCache> {
        let guard = self.shared.lock().await;
        guard.tracked.get(pr).map(|state| state.etags.clone())
    }

    /// Returns the number of per-PR serialization locks currently retained (diagnostic helper).
    pub async fn active_pr_lock_count(&self) -> usize {
        let guard = self.shared.lock().await;
        guard.pr_locks.len()
    }

    /// Returns the currently active rate-limit backoff deadline, if any.
    pub async fn next_allowed_at(&self) -> Option<DateTime<Utc>> {
        let mut guard = self.shared.lock().await;
        guard
            .active_backoff(Utc::now())
            .map(|backoff| backoff.next_allowed_at)
    }

    /// Signals the background [`GitHubPoller::run`] loop to exit cleanly.
    pub fn shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
        self.wake.notify_waiters();
    }
}

/// Outbound-only adaptive conditional-GET GitHub PR, CI, and review poller.
pub struct GitHubPoller<S: ReviewGateStore> {
    client: GitHubConditionalClient,
    store: Arc<S>,
    shared: Arc<Mutex<PollerSharedState>>,
    registration_lock: Arc<Mutex<()>>,
    wake: Arc<Notify>,
    shutdown_rx: watch::Receiver<bool>,
    event_tx: mpsc::Sender<PullRequestEvent>,
}

impl<S: ReviewGateStore> GitHubPoller<S> {
    /// Creates a new poller, returning `(poller, handle, events_rx)` using the default bounded
    /// event channel capacity.
    pub fn new(
        config: GitHubPollerConfig,
        store: Arc<S>,
    ) -> Result<(Self, GitHubPollerHandle, mpsc::Receiver<PullRequestEvent>), GitHubPollerError>
    {
        let (event_tx, event_rx) = mpsc::channel(DEFAULT_EVENT_CHANNEL_CAPACITY);
        let (poller, handle) = Self::with_event_sender(config, store, event_tx)?;
        Ok((poller, handle, event_rx))
    }

    /// Creates a new poller emitting events into a caller-supplied `mpsc::Sender`.
    pub fn with_event_sender(
        config: GitHubPollerConfig,
        store: Arc<S>,
        event_tx: mpsc::Sender<PullRequestEvent>,
    ) -> Result<(Self, GitHubPollerHandle), GitHubPollerError> {
        let client = GitHubConditionalClient::new(config)?;
        let shared = Arc::new(Mutex::new(PollerSharedState::new()));
        let registration_lock = Arc::new(Mutex::new(()));
        let wake = Arc::new(Notify::new());
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let handle = GitHubPollerHandle {
            shared: Arc::clone(&shared),
            registration_lock: Arc::clone(&registration_lock),
            wake: Arc::clone(&wake),
            shutdown_tx,
        };

        let poller = Self {
            client,
            store,
            shared,
            registration_lock,
            wake,
            shutdown_rx,
            event_tx,
        };

        Ok((poller, handle))
    }

    /// Returns a reference to the underlying conditional-GET GitHub client.
    pub const fn client(&self) -> &GitHubConditionalClient {
        &self.client
    }

    /// Runs a single synchronous polling pass across all currently tracked PRs, committing each
    /// stage atomically, emitting resulting events, and returning the full sweep summary.
    pub async fn poll_once(&self) -> PollCycleOutcome {
        let mut outcome = PollCycleOutcome::default();
        let now = Utc::now();

        let (prs, active_backoff) = {
            let mut guard = self.shared.lock().await;
            if let Some(backoff) = guard.active_backoff(now) {
                (Vec::new(), Some(backoff))
            } else {
                guard.priority_queue.clear();
                (guard.tracked.keys().cloned().collect(), None)
            }
        };

        if let Some(backoff) = active_backoff {
            outcome.deferred_until = Some(backoff.next_allowed_at);
            return outcome;
        }

        for pr in prs {
            let (pr_events, pr_error) = self.poll_single_pr(&pr).await;
            outcome.events.extend(pr_events);

            match pr_error {
                None => {
                    outcome.polled_prs.push(pr);
                }
                Some(GitHubPollerError::RateLimited(backoff)) => {
                    outcome.deferred_until = Some(backoff.next_allowed_at);
                    outcome
                        .errors
                        .push((pr, GitHubPollerError::RateLimited(backoff)));
                    break;
                }
                Some(err) => {
                    outcome.errors.push((pr, err));
                }
            }

            let maybe_deferred = {
                let mut guard = self.shared.lock().await;
                guard.active_backoff(Utc::now()).map(|b| b.next_allowed_at)
            };
            if let Some(deadline) = maybe_deferred {
                outcome.deferred_until = Some(deadline);
                break;
            }
        }

        let mut guard = self.shared.lock().await;
        outcome.last_rate_limit = guard.last_rate_limit.clone();
        if outcome.events.is_empty() {
            guard.consecutive_idle_cycles = guard.consecutive_idle_cycles.saturating_add(1);
        } else {
            guard.consecutive_idle_cycles = 0;
        }

        outcome
    }

    /// Polls a single tracked pull request immediately, serialized per PR and respecting any
    /// active rate-limit backoff.
    pub async fn poll_pr(
        &self,
        pr: &PullRequestRef,
    ) -> Result<Vec<PullRequestEvent>, GitHubPollerError> {
        let now = Utc::now();
        {
            let mut guard = self.shared.lock().await;
            if let Some(backoff) = guard.active_backoff(now) {
                return Err(GitHubPollerError::RateLimited(backoff));
            }
        }

        let (events, err) = self.poll_single_pr(pr).await;
        match err {
            None => Ok(events),
            Some(other) => Err(other),
        }
    }

    /// Runs the adaptive background polling loop until [`GitHubPollerHandle::shutdown`] is called
    /// or all [`GitHubPollerHandle`] clones are dropped.
    pub async fn run(mut self) {
        info!("starting outbound GitHub conditional-GET poller");

        loop {
            if *self.shutdown_rx.borrow() {
                break;
            }

            if let Some(priority_pr) = self.pop_priority_if_allowed().await {
                if let Err(err) = self.poll_pr(&priority_pr).await {
                    warn!(
                        pr_repo = %priority_pr.repository(),
                        pr_number = priority_pr.number(),
                        error = %err,
                        "priority GitHub PR refresh failed"
                    );
                }
                continue;
            }

            let delay = self.compute_next_sleep_duration().await;
            debug!(
                delay_ms = delay.as_millis(),
                "GitHub poller sleeping until next tick"
            );

            tokio::select! {
                changed = self.shutdown_rx.changed() => {
                    if changed.is_err() || *self.shutdown_rx.borrow() {
                        break;
                    }
                }
                _ = self.wake.notified() => {}
                _ = tokio::time::sleep(delay) => {
                    let outcome = self.poll_once().await;
                    for (pr, err) in &outcome.errors {
                        warn!(
                            pr_repo = %pr.repository(),
                            pr_number = pr.number(),
                            error = %err,
                            "GitHub PR poll cycle error"
                        );
                    }
                }
            }
        }

        info!("stopped outbound GitHub conditional-GET poller");
    }

    async fn pop_priority_if_allowed(&self) -> Option<PullRequestRef> {
        let mut guard = self.shared.lock().await;
        if guard.active_backoff(Utc::now()).is_some() {
            return None;
        }
        while let Some(pr) = guard.priority_queue.pop_front() {
            if guard.tracked.contains_key(&pr) {
                return Some(pr);
            }
        }
        None
    }

    async fn compute_next_sleep_duration(&self) -> Duration {
        let config = self.client.config();
        let now = Utc::now();
        let mut guard = self.shared.lock().await;

        if let Some(backoff) = guard.active_backoff(now) {
            return (backoff.next_allowed_at - now)
                .to_std()
                .unwrap_or(Duration::from_millis(50));
        }

        let unit = guard.next_unit_f64();
        let has_tracked = !guard.tracked.is_empty();
        let low_quota = guard
            .last_rate_limit
            .as_ref()
            .and_then(|rl| rl.remaining)
            .filter(|&rem| rem > 0 && rem <= config.low_quota_threshold);

        compute_adaptive_delay(
            config.active_poll_interval,
            config.idle_backoff_max_interval,
            config.jitter_ratio,
            has_tracked,
            guard.consecutive_idle_cycles,
            low_quota,
            config.low_quota_threshold,
            unit,
        )
    }

    /// Acquires the per-PR serialization lock, runs [`Self::poll_single_pr_locked`], releases
    /// the guard, and sweeps `pr_locks` when the PR is no longer tracked and no other waiter holds
    /// the lock.
    async fn poll_single_pr(
        &self,
        pr: &PullRequestRef,
    ) -> (Vec<PullRequestEvent>, Option<GitHubPollerError>) {
        let pr_lock = {
            let mut guard = self.shared.lock().await;
            if !guard.tracked.contains_key(pr) {
                return (Vec::new(), None);
            }
            guard.pr_lock(pr)
        };

        let result = {
            let _serial_guard = pr_lock.lock().await;
            self.poll_single_pr_locked(pr).await
        };

        {
            let mut guard = self.shared.lock().await;
            if !guard.tracked.contains_key(pr)
                && guard.pr_locks.get(pr).is_some_and(|existing| {
                    Arc::ptr_eq(existing, &pr_lock) && Arc::strong_count(&pr_lock) == 2
                })
            {
                guard.pr_locks.remove(pr);
            }
        }

        result
    }

    async fn poll_single_pr_locked(
        &self,
        pr: &PullRequestRef,
    ) -> (Vec<PullRequestEvent>, Option<GitHubPollerError>) {
        let (mut state, active_backoff) = {
            let mut guard = self.shared.lock().await;
            if let Some(backoff) = guard.active_backoff(Utc::now()) {
                return (Vec::new(), Some(GitHubPollerError::RateLimited(backoff)));
            }
            let Some(existing) = guard.tracked.get(pr) else {
                return (Vec::new(), None);
            };
            (existing.clone(), None::<RateLimitBackoff>)
        };
        let _ = active_backoff;
        let reg_id = state.registration_id;
        let mut emitted = Vec::new();

        // Stage 1: Conditional GET for PR metadata.
        let mut latest_gate = match self
            .fetch_and_apply_metadata(pr, reg_id, &mut state, &mut emitted)
            .await
        {
            Ok(MetadataStageResult::Continue(gate)) => gate,
            Ok(MetadataStageResult::Stop) => return (emitted, None),
            Err(err) => {
                self.record_rate_limit_error(&err).await;
                return (emitted, Some(err));
            }
        };

        if self.is_currently_rate_limited().await {
            return (emitted, None);
        }

        // Stage 2: Conditional GET for check runs strictly scoped to current head SHA.
        if let Some(current_head_sha) = state.last_head_sha.clone() {
            let cached_pages = state.etags.check_runs_pages_for(&current_head_sha).to_vec();
            let checks_fetch = match self
                .client
                .fetch_check_runs(pr, &current_head_sha, &cached_pages)
                .await
            {
                Ok(fetch) => fetch,
                Err(err) => {
                    self.record_rate_limit_error(&err).await;
                    return (emitted, Some(err));
                }
            };
            self.observe_rate_limit(checks_fetch.rate_limit()).await;

            match checks_fetch {
                PaginatedConditionalFetch::NotModified { pages, .. } => {
                    if !pages.is_empty() {
                        state.etags.set_check_runs_pages(&current_head_sha, pages);
                        if !self.commit_state_if_matching(pr, reg_id, &state).await {
                            return (emitted, None);
                        }
                    }
                }
                PaginatedConditionalFetch::Modified { items, pages, .. } => {
                    let ci_event = {
                        let _reg_guard = self.registration_lock.lock().await;
                        if !self.sync_active_registration(pr, reg_id, &mut state).await {
                            return (emitted, None);
                        }
                        let ev = reconcile_check_runs(&mut state, &current_head_sha, &items);
                        state.etags.set_check_runs_pages(&current_head_sha, pages);
                        if !self.commit_state_if_matching(pr, reg_id, &state).await {
                            return (emitted, None);
                        }
                        ev
                    };
                    if let Some(event) = ci_event {
                        self.emit_events(&[event], &mut emitted).await;
                    }
                }
            }
        }

        if self.is_currently_rate_limited().await {
            return (emitted, None);
        }

        // Stage 3: Conditional GET for PR reviews and idempotent ReviewGate ingestion.
        if state.last_head_sha.is_some() {
            // Sync any `reviewer_filter` invalidation that occurred during Stage 1/2 before
            // selecting cached `If-None-Match` review ETags.
            if !self
                .sync_reviews_cache_before_fetch(pr, reg_id, &mut state)
                .await
            {
                return (emitted, None);
            }
            let cached_pages = state.etags.reviews_pages().to_vec();
            let reviews_fetch = match self.client.fetch_reviews(pr, &cached_pages).await {
                Ok(fetch) => fetch,
                Err(err) => {
                    self.record_rate_limit_error(&err).await;
                    return (emitted, Some(err));
                }
            };
            self.observe_rate_limit(reviews_fetch.rate_limit()).await;

            match reviews_fetch {
                PaginatedConditionalFetch::NotModified { pages, .. } => {
                    if !pages.is_empty() {
                        state.etags.set_reviews_pages(pages);
                        let _ = self.commit_state_if_matching(pr, reg_id, &state).await;
                    }
                }
                PaginatedConditionalFetch::Modified { items, pages, .. } => {
                    let first_pass = self
                        .apply_reviews_pass(
                            pr,
                            reg_id,
                            &mut state,
                            &items,
                            &pages,
                            latest_gate.take(),
                            false,
                        )
                        .await;
                    let outcome = match first_pass {
                        Ok(Some(out)) => out,
                        Ok(None) => return (emitted, None),
                        Err(err) => {
                            self.record_rate_limit_error(&err).await;
                            return (emitted, Some(err));
                        }
                    };
                    if let Some(event) = outcome.event {
                        self.emit_events(&[event], &mut emitted).await;
                    }

                    if outcome.deferred_unknown_sha && !self.is_currently_rate_limited().await {
                        // Unknown decisive review SHA: re-check PR metadata once so a commit
                        // pushed between Stage 1 and Stage 3 advances the gate before binding.
                        let refreshed_gate = match self
                            .fetch_and_apply_metadata(pr, reg_id, &mut state, &mut emitted)
                            .await
                        {
                            Ok(MetadataStageResult::Continue(maybe_gate)) => {
                                maybe_gate.or(Some(outcome.gate))
                            }
                            Ok(MetadataStageResult::Stop) => return (emitted, None),
                            Err(err) => {
                                self.record_rate_limit_error(&err).await;
                                return (emitted, Some(err));
                            }
                        };

                        let second_pass = self
                            .apply_reviews_pass(
                                pr,
                                reg_id,
                                &mut state,
                                &items,
                                &pages,
                                refreshed_gate,
                                true,
                            )
                            .await;
                        match second_pass {
                            Ok(Some(final_out)) => {
                                if let Some(event) = final_out.event {
                                    self.emit_events(&[event], &mut emitted).await;
                                }
                            }
                            Ok(None) => return (emitted, None),
                            Err(err) => {
                                self.record_rate_limit_error(&err).await;
                                return (emitted, Some(err));
                            }
                        }
                    }
                }
            }
        }

        (emitted, None)
    }

    async fn fetch_and_apply_metadata(
        &self,
        pr: &PullRequestRef,
        reg_id: u64,
        state: &mut PullRequestTrackerState,
        emitted: &mut Vec<PullRequestEvent>,
    ) -> Result<MetadataStageResult, GitHubPollerError> {
        let pr_fetch = self
            .client
            .fetch_pull_request(pr, state.etags.pr_etag())
            .await?;
        self.observe_rate_limit(pr_fetch.rate_limit()).await;

        match pr_fetch {
            ConditionalFetch::NotModified { .. } => Ok(MetadataStageResult::Continue(None)),
            ConditionalFetch::Modified { data, etag, .. } => {
                let (result, stage_events) = {
                    let _reg_guard = self.registration_lock.lock().await;
                    if !self.sync_active_registration(pr, reg_id, state).await {
                        return Ok(MetadataStageResult::Stop);
                    }
                    match reconcile_pull_request_metadata(
                        state,
                        &data,
                        self.client.config().default_review_policy,
                        self.store.as_ref(),
                    )
                    .await?
                    {
                        MetadataReconcileOutcome::Terminal { events } => {
                            let removed = self.remove_tracked_pr_if_matching(pr, reg_id).await;
                            let to_emit = if removed { events } else { Vec::new() };
                            (MetadataStageResult::Stop, to_emit)
                        }
                        MetadataReconcileOutcome::Open {
                            head_sha,
                            head_changed,
                            gate,
                            events,
                        } => {
                            state.etags.set_pr_etag(etag);
                            if head_changed {
                                state.etags.rotate_check_runs_head(&head_sha);
                            }
                            if !self.commit_state_if_matching(pr, reg_id, state).await {
                                return Ok(MetadataStageResult::Stop);
                            }
                            (MetadataStageResult::Continue(Some(gate)), events)
                        }
                    }
                };
                self.emit_events(&stage_events, emitted).await;
                Ok(result)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn apply_reviews_pass(
        &self,
        pr: &PullRequestRef,
        reg_id: u64,
        state: &mut PullRequestTrackerState,
        items: &[super::types::GitHubReview],
        pages: &[super::client::CachedPage<super::types::GitHubReview>],
        known_gate: Option<ReviewGate>,
        allow_pretracking_fallback: bool,
    ) -> Result<Option<super::state::ReconcileReviewsOutcome>, GitHubPollerError> {
        let _reg_guard = self.registration_lock.lock().await;
        if !self.sync_active_registration(pr, reg_id, state).await {
            return Ok(None);
        }
        // Capture the live filter version under `registration_lock`, but only advance
        // `state.reviews_filter_version` when this pass actually commits `pages` so a deferred
        // Pass 1 can never overwrite a concurrent `reviewer_filter` cache invalidation.
        let synced_filter_version = {
            let guard = self.shared.lock().await;
            guard
                .tracked
                .get(pr)
                .filter(|slot| slot.registration_id == reg_id)
                .map(|slot| slot.reviews_filter_version)
        };
        let gate = match known_gate {
            Some(g) => g,
            None => match self
                .store
                .get_gate(&state.tracked.org_id, &state.tracked.pr)
                .await?
            {
                Some(g) => g,
                None => return Ok(None),
            },
        };
        let outcome = reconcile_reviews(
            state,
            items,
            &self.client.config().reviewer_filter,
            self.store.as_ref(),
            gate,
            allow_pretracking_fallback,
        )
        .await?;
        if !outcome.deferred_unknown_sha || allow_pretracking_fallback {
            state.etags.set_reviews_pages(pages.to_vec());
            if let Some(version) = synced_filter_version {
                state.reviews_filter_version = version;
            }
        }
        if !self.commit_state_if_matching(pr, reg_id, state).await {
            return Ok(None);
        }
        Ok(Some(outcome))
    }

    async fn emit_events(&self, events: &[PullRequestEvent], emitted: &mut Vec<PullRequestEvent>) {
        for event in events {
            let _ = self.event_tx.send(event.clone()).await;
            emitted.push(event.clone());
        }
    }

    async fn observe_rate_limit(&self, rate_limit: &RateLimitInfo) {
        let now = Utc::now();
        let config = self.client.config();
        let mut guard = self.shared.lock().await;
        guard.last_rate_limit = Some(rate_limit.clone());

        if requires_proactive_backoff(rate_limit) {
            let backoff = compute_rate_limit_backoff(
                None,
                rate_limit,
                now,
                config.active_poll_interval,
                config.idle_backoff_max_interval,
                "GitHub API rate-limit quota exhausted".to_string(),
            );
            guard.record_backoff(backoff);
        }
    }

    async fn record_rate_limit_error(&self, err: &GitHubPollerError) {
        if let GitHubPollerError::RateLimited(backoff) = err {
            let mut guard = self.shared.lock().await;
            guard.record_backoff(backoff.clone());
        }
    }

    async fn is_currently_rate_limited(&self) -> bool {
        let mut guard = self.shared.lock().await;
        guard.active_backoff(Utc::now()).is_some()
    }

    async fn sync_reviews_cache_before_fetch(
        &self,
        pr: &PullRequestRef,
        expected_reg_id: u64,
        state: &mut PullRequestTrackerState,
    ) -> bool {
        let guard = self.shared.lock().await;
        let Some(slot) = guard.tracked.get(pr) else {
            return false;
        };
        if slot.registration_id != expected_reg_id {
            return false;
        }
        if slot.reviews_filter_version != state.reviews_filter_version {
            state.reviews_filter_version = slot.reviews_filter_version;
            state
                .etags
                .set_reviews_pages(slot.etags.reviews_pages().to_vec());
        }
        true
    }

    async fn sync_active_registration(
        &self,
        pr: &PullRequestRef,
        expected_reg_id: u64,
        state: &mut PullRequestTrackerState,
    ) -> bool {
        let guard = self.shared.lock().await;
        let Some(slot) = guard.tracked.get(pr) else {
            return false;
        };
        if slot.registration_id != expected_reg_id {
            return false;
        }
        state.tracked = slot.tracked.clone();
        true
    }

    async fn commit_state_if_matching(
        &self,
        pr: &PullRequestRef,
        expected_reg_id: u64,
        updated: &PullRequestTrackerState,
    ) -> bool {
        let mut guard = self.shared.lock().await;
        let Some(slot) = guard.tracked.get_mut(pr) else {
            return false;
        };
        if slot.registration_id != expected_reg_id {
            return false;
        }
        let latest_registration = slot.tracked.clone();
        let latest_filter_version = slot.reviews_filter_version;
        let preserved_reviews_pages = if latest_filter_version != updated.reviews_filter_version {
            Some(slot.etags.reviews_pages().to_vec())
        } else {
            None
        };
        *slot = updated.clone();
        slot.tracked = latest_registration;
        slot.reviews_filter_version = latest_filter_version;
        if let Some(pages) = preserved_reviews_pages {
            slot.etags.set_reviews_pages(pages);
        }
        true
    }

    async fn remove_tracked_pr_if_matching(
        &self,
        pr: &PullRequestRef,
        expected_reg_id: u64,
    ) -> bool {
        let mut guard = self.shared.lock().await;
        let matches = guard
            .tracked
            .get(pr)
            .is_some_and(|slot| slot.registration_id == expected_reg_id);
        if !matches {
            return false;
        }
        guard.priority_queue.retain(|queued| queued != pr);
        guard.tracked.remove(pr);
        true
    }
}

enum MetadataStageResult {
    Continue(Option<ReviewGate>),
    Stop,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn compute_adaptive_delay(
    active_interval: Duration,
    idle_max_interval: Duration,
    jitter_ratio: f64,
    has_tracked_prs: bool,
    consecutive_idle_cycles: u32,
    low_quota_remaining: Option<u64>,
    low_quota_threshold: u64,
    unit_random: f64,
) -> Duration {
    let base = if !has_tracked_prs {
        let shift = consecutive_idle_cycles.min(6);
        let factor = 1u32 << shift;
        active_interval
            .saturating_mul(factor)
            .min(idle_max_interval)
    } else if let Some(remaining) = low_quota_remaining
        && low_quota_threshold > 0
    {
        let pressure = 1.0 - (remaining as f64 / low_quota_threshold as f64).clamp(0.0, 1.0);
        let active_secs = active_interval.as_secs_f64();
        let max_secs = idle_max_interval.as_secs_f64();
        let stretched = active_secs + (max_secs - active_secs) * pressure;
        Duration::from_secs_f64(stretched.clamp(active_secs, max_secs))
    } else {
        active_interval
    };

    let clamped_unit = if unit_random.is_finite() {
        unit_random.clamp(0.0, 1.0)
    } else {
        0.5
    };
    let offset = (clamped_unit * 2.0 - 1.0) * jitter_ratio.clamp(0.0, 0.5);
    let max_secs = idle_max_interval.as_secs_f64().max(0.001);
    let jittered = (base.as_secs_f64() * (1.0 + offset)).clamp(0.001, max_secs);
    Duration::from_secs_f64(jittered)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adaptive_delay_stretches_when_idle_or_low_quota_and_respects_bounds() {
        let active = Duration::from_secs(20);
        let max_idle = Duration::from_secs(120);

        let active_mid = compute_adaptive_delay(active, max_idle, 0.0, true, 0, None, 50, 0.5);
        assert_eq!(active_mid, Duration::from_secs(20));

        let throttled = compute_adaptive_delay(active, max_idle, 0.0, true, 0, Some(25), 50, 0.5);
        assert_eq!(throttled, Duration::from_secs(70));

        let idle = compute_adaptive_delay(active, max_idle, 0.0, false, 4, None, 50, 0.5);
        assert_eq!(idle, Duration::from_secs(120));

        let low = compute_adaptive_delay(active, max_idle, 0.15, true, 0, None, 50, 0.0);
        let high = compute_adaptive_delay(active, max_idle, 0.15, true, 0, None, 50, 1.0);
        assert_eq!(low, Duration::from_secs(17));
        assert_eq!(high, Duration::from_secs(23));
    }

    #[test]
    fn record_backoff_preserves_later_active_deadline() {
        let now = Utc::now();
        let mut state = PollerSharedState::new();

        let longer = RateLimitBackoff {
            next_allowed_at: now + chrono::Duration::seconds(120),
            status: Some(429),
            remaining: Some(0),
            reset_at: Some(now + chrono::Duration::seconds(120)),
            retry_after: Some(Duration::from_secs(120)),
            reason: "secondary rate limit".to_string(),
        };
        let shorter = RateLimitBackoff {
            next_allowed_at: now + chrono::Duration::seconds(30),
            status: Some(403),
            remaining: Some(0),
            reset_at: Some(now + chrono::Duration::seconds(30)),
            retry_after: Some(Duration::from_secs(30)),
            reason: "shorter backoff".to_string(),
        };
        let even_longer = RateLimitBackoff {
            next_allowed_at: now + chrono::Duration::seconds(300),
            status: Some(429),
            remaining: Some(0),
            reset_at: Some(now + chrono::Duration::seconds(300)),
            retry_after: Some(Duration::from_secs(300)),
            reason: "extended backoff".to_string(),
        };

        state.record_backoff(longer.clone());
        state.record_backoff(shorter);
        assert_eq!(
            state.active_backoff(now).expect("active").next_allowed_at,
            longer.next_allowed_at
        );

        state.record_backoff(even_longer.clone());
        assert_eq!(
            state.active_backoff(now).expect("active").next_allowed_at,
            even_longer.next_allowed_at
        );
    }
}
