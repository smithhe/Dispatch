//! Lightweight, dependency-free per-client token-bucket rate limiter for unauthenticated
//! authentication and host-linking endpoints.

use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, Ipv6Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Json;
use axum::extract::{ConnectInfo, Request, State};
use axum::http::header::{CACHE_CONTROL, PRAGMA, RETRY_AFTER};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use dispatch_core::config::canonicalize_ip_addr;

use super::ErrorResponse;

const X_FORWARDED_FOR: HeaderName = HeaderName::from_static("x-forwarded-for");

/// Default burst capacity per client IP across unauthenticated auth endpoints.
///
/// Generous enough that legitimate logins and normal test suites are never throttled, while
/// ensuring a single client cannot exhaust the 512-slot [`super::oidc::PendingFlowStore`]
/// within a 10-minute pending-flow TTL window (`30 + 600 / 3 = 230 < 512`).
pub const DEFAULT_AUTH_RATE_LIMIT_BURST: u32 = 30;

/// Default token replenishment interval per client IP (1 token every 3 seconds = 20 req/min).
pub const DEFAULT_AUTH_RATE_LIMIT_REFILL_INTERVAL: Duration = Duration::from_secs(3);

/// Hard upper bound on concurrently tracked client buckets to prevent unbounded memory growth.
pub const DEFAULT_MAX_TRACKED_CLIENTS: usize = 16_384;

/// Rate-limit bucket key derived from the effective client IP address when available, with a safe
/// shared fallback for in-process `tower::ServiceExt::oneshot` requests without `ConnectInfo`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RateLimitClientKey {
    Ip(IpAddr),
    Fallback,
}

impl RateLimitClientKey {
    /// Constructs a canonical bucket key from a client IP address:
    /// - IPv4-mapped IPv6 (`::ffff:a.b.c.d`) is normalized to IPv4 first.
    /// - Loopback IPv6 (`::1`) stays loopback/distinct.
    /// - All other IPv6 addresses are masked to their `/64` prefix.
    pub fn from_ip(ip: IpAddr) -> Self {
        Self::Ip(normalize_rate_limit_ip(ip))
    }

    /// Returns this key with IPv4-mapped IPv6 normalization and IPv6 `/64` bucketing applied.
    pub fn normalized(self) -> Self {
        match self {
            Self::Ip(ip) => Self::from_ip(ip),
            Self::Fallback => Self::Fallback,
        }
    }
}

/// Normalized set of reverse-proxy IP addresses whose `X-Forwarded-For` headers are trusted.
///
/// IPv4-mapped IPv6 addresses (`::ffff:a.b.c.d`) are canonicalized to IPv4 on insertion and
/// lookup so dual-stack sockets and configuration entries match consistently. IPv6 proxy
/// membership uses exact address equality (never `/64` widening) so untrusted neighbors in the
/// same `/64` cannot spoof forwarding headers.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TrustedProxySet {
    ips: HashSet<IpAddr>,
}

impl TrustedProxySet {
    /// Builds a normalized [`TrustedProxySet`] from an iterator of configured proxy IPs.
    pub fn new(ips: impl IntoIterator<Item = IpAddr>) -> Self {
        Self {
            ips: ips.into_iter().map(canonicalize_ip_addr).collect(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.ips.is_empty()
    }

    pub fn contains(&self, ip: IpAddr) -> bool {
        self.ips.contains(&canonicalize_ip_addr(ip))
    }
}

/// Shared state passed to [`auth_rate_limit_middleware`].
#[derive(Debug, Clone)]
pub(crate) struct AuthRateLimitState {
    pub(crate) limiter: Arc<AuthRateLimiter>,
    pub(crate) trusted_proxies: Arc<TrustedProxySet>,
}

#[derive(Debug, Clone, Copy)]
struct BucketState {
    tokens: u32,
    last_refill: Instant,
}

#[derive(Debug, Default)]
struct RateLimiterState {
    buckets: HashMap<RateLimitClientKey, BucketState>,
    /// Earliest monotonic instant at which at least one tracked bucket is expected to fully
    /// refill and become prunable. Cached when `prune_idle` leaves `buckets` at capacity so
    /// unknown clients fail closed in O(1) without rescanning every bucket on each request.
    next_prune_at: Option<Instant>,
    #[cfg(test)]
    prune_scans: usize,
}

/// Bounded in-memory token-bucket rate limiter keyed by [`RateLimitClientKey`].
#[derive(Debug)]
pub struct AuthRateLimiter {
    burst: u32,
    refill_interval: Duration,
    max_tracked_clients: usize,
    state: Mutex<RateLimiterState>,
}

impl Default for AuthRateLimiter {
    fn default() -> Self {
        Self::new()
    }
}

impl AuthRateLimiter {
    /// Creates an [`AuthRateLimiter`] with production-safe defaults.
    pub fn new() -> Self {
        Self::with_config(
            DEFAULT_AUTH_RATE_LIMIT_BURST,
            DEFAULT_AUTH_RATE_LIMIT_REFILL_INTERVAL,
            DEFAULT_MAX_TRACKED_CLIENTS,
        )
    }

    /// Creates an [`AuthRateLimiter`] with explicit burst, refill interval, and client cap.
    pub fn with_config(burst: u32, refill_interval: Duration, max_tracked_clients: usize) -> Self {
        let burst = burst.max(1);
        let refill_interval = if refill_interval.is_zero() {
            Duration::from_millis(1)
        } else {
            refill_interval
        };
        let max_tracked_clients = max_tracked_clients.max(1);
        Self {
            burst,
            refill_interval,
            max_tracked_clients,
            state: Mutex::new(RateLimiterState::default()),
        }
    }

    /// Attempts to consume one token for `key` at the current monotonic instant.
    ///
    /// Returns `Ok(())` if permitted, or `Err(retry_after_secs)` (always `>= 1`) when throttled.
    pub fn check(&self, key: RateLimitClientKey) -> Result<(), u64> {
        self.check_at(key, Instant::now())
    }

    pub(crate) fn check_at(&self, key: RateLimitClientKey, now: Instant) -> Result<(), u64> {
        let key = key.normalized();
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());

        if !state.buckets.contains_key(&key) && state.buckets.len() >= self.max_tracked_clients {
            if let Some(next_prune_at) = state.next_prune_at {
                if now < next_prune_at {
                    return Err(ceil_secs_at_least_one(
                        next_prune_at.saturating_duration_since(now),
                    ));
                }
                state.next_prune_at = None;
            }

            let before = state.buckets.len();
            #[cfg(test)]
            {
                state.prune_scans += 1;
            }
            self.prune_idle(&mut state.buckets, now);
            if state.buckets.len() < before {
                state.next_prune_at = None;
            }
            if state.buckets.len() >= self.max_tracked_clients {
                let (next_prune_at, retry_after) = self.soonest_full_refill(&state.buckets, now);
                state.next_prune_at = next_prune_at;
                return Err(retry_after);
            }
        }

        let entry = state.buckets.entry(key).or_insert(BucketState {
            tokens: self.burst,
            last_refill: now,
        });

        let elapsed = now.saturating_duration_since(entry.last_refill);
        let interval_nanos = self.refill_interval.as_nanos();
        let refilled = (elapsed.as_nanos() / interval_nanos).min(u128::from(self.burst)) as u32;
        if refilled > 0 {
            entry.tokens = entry.tokens.saturating_add(refilled).min(self.burst);
            if entry.tokens >= self.burst {
                entry.last_refill = now;
            } else {
                let advance = self.refill_interval.saturating_mul(refilled);
                entry.last_refill = entry
                    .last_refill
                    .checked_add(advance)
                    .filter(|&next| next <= now)
                    .unwrap_or(now);
            }
        }

        if entry.tokens > 0 {
            entry.tokens -= 1;
            Ok(())
        } else {
            let since_refill = now.saturating_duration_since(entry.last_refill);
            let remaining = self.refill_interval.saturating_sub(since_refill);
            Err(ceil_secs_at_least_one(remaining))
        }
    }

    fn prune_idle(&self, buckets: &mut HashMap<RateLimitClientKey, BucketState>, now: Instant) {
        let interval_nanos = self.refill_interval.as_nanos();
        buckets.retain(|_, state| {
            let elapsed = now.saturating_duration_since(state.last_refill);
            let refilled = (elapsed.as_nanos() / interval_nanos).min(u128::from(self.burst)) as u32;
            state.tokens.saturating_add(refilled) < self.burst
        });
    }

    fn soonest_full_refill(
        &self,
        buckets: &HashMap<RateLimitClientKey, BucketState>,
        now: Instant,
    ) -> (Option<Instant>, u64) {
        let interval_nanos = self.refill_interval.as_nanos();
        let mut soonest: Option<Duration> = None;
        for state in buckets.values() {
            let elapsed = now.saturating_duration_since(state.last_refill);
            let refilled = (elapsed.as_nanos() / interval_nanos).min(u128::from(self.burst)) as u32;
            let current_tokens = state.tokens.saturating_add(refilled).min(self.burst);
            let missing = self.burst.saturating_sub(current_tokens);
            if missing == 0 {
                return (None, 1);
            }
            let advance = self.refill_interval.saturating_mul(refilled);
            let logical_last_refill = state
                .last_refill
                .checked_add(advance)
                .filter(|&next| next <= now)
                .unwrap_or(now);
            let since_tick = now.saturating_duration_since(logical_last_refill);
            let wait_for_full = self
                .refill_interval
                .saturating_mul(missing)
                .saturating_sub(since_tick);
            soonest = Some(match soonest {
                Some(cur) => cur.min(wait_for_full),
                None => wait_for_full,
            });
        }
        let Some(wait) = soonest else {
            return (None, 1);
        };
        let next_prune_at = if wait.is_zero() {
            None
        } else {
            now.checked_add(wait)
        };
        (next_prune_at, ceil_secs_at_least_one(wait))
    }

    #[cfg(test)]
    pub(crate) fn tracked_clients(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .buckets
            .len()
    }

    #[cfg(test)]
    pub(crate) fn prune_scans(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .prune_scans
    }

    #[cfg(test)]
    pub(crate) fn cached_next_prune_at(&self) -> Option<Instant> {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .next_prune_at
    }
}

fn ceil_secs_at_least_one(duration: Duration) -> u64 {
    let secs = duration
        .as_secs()
        .saturating_add(u64::from(duration.subsec_nanos() > 0));
    secs.max(1)
}

pub(crate) fn is_rate_limited_auth_endpoint(method: &Method, path: &str) -> bool {
    match path {
        // Axum serves `HEAD` through `GET` handlers, so throttle both to prevent bypassing
        // `/api/v1/auth/login` or `/api/v1/auth/callback` limits with `HEAD` requests.
        "/api/v1/auth/login" | "/api/v1/auth/callback" => {
            matches!(*method, Method::GET | Method::HEAD)
        }
        "/api/v1/auth/desktop/start" | "/api/v1/auth/desktop/exchange" | "/api/v1/hosts/link" => {
            *method == Method::POST
        }
        _ => false,
    }
}

/// Normalizes a client IP address into its rate-limit bucket IP:
/// - IPv4-mapped IPv6 (`::ffff:a.b.c.d`) is converted to IPv4 first so dual-stack sockets share
///   one bucket per IPv4 peer.
/// - Loopback IPv6 (`::1`) is preserved intact so loopback stays distinct from `::/64`.
/// - All other IPv6 addresses have their lower 64 bits cleared (`segments[4..8] = [0; 4]`) so
///   addresses in the same `/64` allocation share a single bucket.
pub(crate) fn normalize_rate_limit_ip(ip: IpAddr) -> IpAddr {
    match canonicalize_ip_addr(ip) {
        IpAddr::V4(v4) => IpAddr::V4(v4),
        IpAddr::V6(v6) if v6.is_loopback() => IpAddr::V6(v6),
        IpAddr::V6(v6) => {
            let [s0, s1, s2, s3, ..] = v6.segments();
            IpAddr::V6(Ipv6Addr::new(s0, s1, s2, s3, 0, 0, 0, 0))
        }
    }
}

/// Parses `X-Forwarded-For` headers from right to left (most recent proxy hop first) and returns
/// the right-most valid IP that is not in `trusted_proxies`.
///
/// Falls back to `peer_ip` if the header is absent, malformed before an untrusted IP is reached,
/// or every listed entry is a trusted proxy. Stopping immediately on a malformed entry prevents
/// walking past a broken proxy hop into client-controlled leftmost values.
fn extract_forwarded_client_ip(
    headers: &HeaderMap,
    peer_ip: IpAddr,
    trusted_proxies: &TrustedProxySet,
) -> IpAddr {
    for value in headers.get_all(&X_FORWARDED_FOR).iter().rev() {
        let Ok(raw) = value.to_str() else {
            return peer_ip;
        };
        for entry in raw.rsplit(',') {
            let trimmed = entry.trim();
            let Ok(parsed) = trimmed.parse::<IpAddr>() else {
                return peer_ip;
            };
            let candidate = canonicalize_ip_addr(parsed);
            if !trusted_proxies.contains(candidate) {
                return candidate;
            }
        }
    }
    peer_ip
}

pub(crate) fn extract_client_key<B>(
    request: &axum::http::Request<B>,
    trusted_proxies: &TrustedProxySet,
) -> RateLimitClientKey {
    let Some(ConnectInfo(addr)) = request.extensions().get::<ConnectInfo<SocketAddr>>() else {
        return RateLimitClientKey::Fallback;
    };

    let peer_ip = canonicalize_ip_addr(addr.ip());
    let effective_ip = if trusted_proxies.contains(peer_ip) {
        extract_forwarded_client_ip(request.headers(), peer_ip, trusted_proxies)
    } else {
        peer_ip
    };

    RateLimitClientKey::from_ip(effective_ip)
}

pub(crate) async fn auth_rate_limit_middleware(
    State(state): State<AuthRateLimitState>,
    request: Request,
    next: Next,
) -> Response {
    if !is_rate_limited_auth_endpoint(request.method(), request.uri().path()) {
        return next.run(request).await;
    }

    let client_key = extract_client_key(&request, &state.trusted_proxies);
    match state.limiter.check(client_key) {
        Ok(()) => next.run(request).await,
        Err(retry_after_secs) => {
            let mut response = (
                StatusCode::TOO_MANY_REQUESTS,
                Json(ErrorResponse {
                    error: "too_many_requests",
                    message: "Too many authentication requests; retry shortly.",
                }),
            )
                .into_response();
            let headers = response.headers_mut();
            headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
            headers.insert(PRAGMA, HeaderValue::from_static("no-cache"));
            if let Ok(val) = HeaderValue::from_str(&retry_after_secs.to_string()) {
                headers.insert(RETRY_AFTER, val);
            }
            response
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, Ipv6Addr};

    use super::*;

    #[test]
    fn token_bucket_enforces_burst_refills_and_isolates_clients() {
        let limiter = AuthRateLimiter::with_config(3, Duration::from_secs(2), 16);
        let t0 = Instant::now();
        let ip_a = RateLimitClientKey::Ip(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 1)));
        let ip_b = RateLimitClientKey::Ip(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 2)));

        assert_eq!(limiter.check_at(ip_a, t0), Ok(()));
        assert_eq!(limiter.check_at(ip_a, t0), Ok(()));
        assert_eq!(limiter.check_at(ip_a, t0), Ok(()));
        assert_eq!(limiter.check_at(ip_a, t0), Err(2));

        // Second IP is completely unaffected.
        assert_eq!(limiter.check_at(ip_b, t0), Ok(()));

        // Partial refill wait still denied with rounded-up Retry-After.
        assert_eq!(
            limiter.check_at(ip_a, t0 + Duration::from_millis(1200)),
            Err(1)
        );

        // One token refills after full interval.
        assert_eq!(limiter.check_at(ip_a, t0 + Duration::from_secs(2)), Ok(()));
        assert_eq!(limiter.check_at(ip_a, t0 + Duration::from_secs(2)), Err(2));
    }

    #[test]
    fn capacity_cap_preserves_active_debt_buckets_and_fails_closed_for_unknown_clients() {
        let limiter = AuthRateLimiter::with_config(2, Duration::from_secs(1), 2);
        let t0 = Instant::now();
        let ip_1 = RateLimitClientKey::Ip(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 1)));
        let ip_2 = RateLimitClientKey::Ip(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 2)));
        let ip_3 = RateLimitClientKey::Ip(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 3)));
        let ip_4 = RateLimitClientKey::Ip(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 4)));

        // Exhaust `ip_1` (0 tokens left) and incur active debt on `ip_2` (1 token left).
        assert_eq!(limiter.check_at(ip_1, t0), Ok(()));
        assert_eq!(limiter.check_at(ip_1, t0), Ok(()));
        assert_eq!(limiter.check_at(ip_1, t0), Err(1));
        assert_eq!(
            limiter.check_at(ip_2, t0 + Duration::from_millis(100)),
            Ok(())
        );
        assert_eq!(limiter.tracked_clients(), 2);

        // At capacity with all tracked buckets holding active debt: unknown `ip_3` fails closed
        // (`429`) instead of evicting `ip_1`'s active debt bucket.
        assert_eq!(
            limiter.check_at(ip_3, t0 + Duration::from_millis(200)),
            Err(1)
        );
        assert_eq!(limiter.tracked_clients(), 2);

        // `ip_1`'s debt bucket MUST still be enforced (not reset by `ip_3`'s pressure).
        assert_eq!(
            limiter.check_at(ip_1, t0 + Duration::from_millis(200)),
            Err(1)
        );
        // `ip_2` is already tracked and can still consume its remaining token.
        assert_eq!(
            limiter.check_at(ip_2, t0 + Duration::from_millis(200)),
            Ok(())
        );
        assert_eq!(
            limiter.check_at(ip_2, t0 + Duration::from_millis(200)),
            Err(1)
        );

        // Keep `ip_1` in debt at t0+1.1s while `ip_2` goes idle and fully refills by t0+2.2s.
        assert_eq!(
            limiter.check_at(ip_1, t0 + Duration::from_millis(1100)),
            Ok(())
        );
        assert_eq!(
            limiter.check_at(ip_1, t0 + Duration::from_millis(1100)),
            Err(1)
        );

        // At t0+2.2s, `ip_2` has fully refilled (idle) while `ip_1` still has debt (1/2 tokens).
        // `ip_3` prunes ONLY idle `ip_2` and succeeds, while `ip_1`'s debt bucket survives.
        assert_eq!(
            limiter.check_at(ip_3, t0 + Duration::from_millis(2200)),
            Ok(())
        );
        assert_eq!(limiter.tracked_clients(), 2);
        assert_eq!(
            limiter.check_at(ip_1, t0 + Duration::from_millis(2200)),
            Ok(())
        );
        assert_eq!(
            limiter.check_at(ip_1, t0 + Duration::from_millis(2200)),
            Err(1)
        );

        // Once all tracked entries refill completely, idle entries are pruned cleanly.
        assert_eq!(limiter.check_at(ip_4, t0 + Duration::from_secs(10)), Ok(()));
        assert_eq!(limiter.tracked_clients(), 1);
    }

    #[test]
    fn capacity_cap_caches_next_prune_at_for_o1_unknown_rejections_and_recovers() {
        let limiter = AuthRateLimiter::with_config(2, Duration::from_secs(3), 2);
        let t0 = Instant::now();
        let ip_1 = RateLimitClientKey::Ip(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 1)));
        let ip_2 = RateLimitClientKey::Ip(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 2)));

        // Fill capacity: `ip_1` needs 6s to fully refill (t0 + 6s); `ip_2` needs 3s (t0 + 3.5s).
        assert_eq!(limiter.check_at(ip_1, t0), Ok(()));
        assert_eq!(limiter.check_at(ip_1, t0), Ok(()));
        assert_eq!(
            limiter.check_at(ip_2, t0 + Duration::from_millis(500)),
            Ok(())
        );
        assert_eq!(limiter.tracked_clients(), 2);
        assert_eq!(limiter.prune_scans(), 0);
        assert_eq!(limiter.cached_next_prune_at(), None);

        // First unknown IP at t0 + 1.0s performs one prune scan, stays at capacity, and caches
        // `next_prune_at = t0 + 3.5s` (retry_after = ceil(2.5s) = 3).
        let first_unknown = RateLimitClientKey::Ip(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 1)));
        assert_eq!(
            limiter.check_at(first_unknown, t0 + Duration::from_secs(1)),
            Err(3)
        );
        assert_eq!(limiter.prune_scans(), 1);
        assert_eq!(
            limiter.cached_next_prune_at(),
            Some(t0 + Duration::from_millis(3500))
        );

        // Flood of distinct unknown IPs before `next_prune_at` hits the O(1) cached fast path
        // without performing any additional O(N) prune scans, while Retry-After counts down.
        for octet in 2..=64u8 {
            let unknown = RateLimitClientKey::Ip(IpAddr::V4(Ipv4Addr::new(203, 0, 113, octet)));
            assert_eq!(
                limiter.check_at(unknown, t0 + Duration::from_secs(2)),
                Err(2)
            );
        }
        assert_eq!(
            limiter.check_at(
                RateLimitClientKey::Ip(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 99))),
                t0 + Duration::from_secs(3),
            ),
            Err(1)
        );
        assert_eq!(
            limiter.prune_scans(),
            1,
            "unknown clients before next_prune_at must not trigger O(N) prune scans"
        );

        // If the soonest bucket (`ip_2`) incurs more debt before `next_prune_at`, the first
        // unknown request at `t0 + 3.5s` runs one scan, stays at capacity, and re-caches the new
        // soonest full-refill instant (`ip_1` at `t0 + 6.0s`).
        assert_eq!(limiter.check_at(ip_2, t0 + Duration::from_secs(2)), Ok(()));
        let probe_at_old_deadline =
            RateLimitClientKey::Ip(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 120)));
        assert_eq!(
            limiter.check_at(probe_at_old_deadline, t0 + Duration::from_millis(3500)),
            Err(3)
        );
        assert_eq!(limiter.prune_scans(), 2);
        assert_eq!(
            limiter.cached_next_prune_at(),
            Some(t0 + Duration::from_secs(6))
        );

        // Fast path again until `t0 + 6.0s`.
        assert_eq!(
            limiter.check_at(
                RateLimitClientKey::Ip(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 121))),
                t0 + Duration::from_secs(5),
            ),
            Err(1)
        );
        assert_eq!(limiter.prune_scans(), 2);

        // Once `next_prune_at` (`t0 + 6.0s`) elapses, `ip_1` is pruned, the cache clears, and the
        // unknown client is admitted cleanly.
        let recovered = RateLimitClientKey::Ip(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 200)));
        assert_eq!(
            limiter.check_at(recovered, t0 + Duration::from_secs(6)),
            Ok(())
        );
        assert_eq!(limiter.prune_scans(), 3);
        assert_eq!(limiter.cached_next_prune_at(), None);
        assert_eq!(limiter.tracked_clients(), 2);
    }

    #[test]
    fn extract_client_key_normalizes_ipv4_mapped_ipv6_and_falls_back_safely() {
        let empty = TrustedProxySet::default();
        let trusted = TrustedProxySet::new([IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1))]);

        let bare = axum::http::Request::builder()
            .header("x-forwarded-for", "203.0.113.9")
            .body(())
            .unwrap();
        assert_eq!(
            extract_client_key(&bare, &empty),
            RateLimitClientKey::Fallback
        );
        // Without ConnectInfo, X-Forwarded-For is never trusted even if trusted proxies are set.
        assert_eq!(
            extract_client_key(&bare, &trusted),
            RateLimitClientKey::Fallback
        );

        let v4_mapped = Ipv6Addr::new(0, 0, 0, 0, 0, 0xffff, 0xc633, 0x640a); // ::ffff:198.51.100.10
        let mut req = axum::http::Request::builder().body(()).unwrap();
        req.extensions_mut()
            .insert(ConnectInfo(SocketAddr::new(IpAddr::V6(v4_mapped), 54321)));
        assert_eq!(
            extract_client_key(&req, &empty),
            RateLimitClientKey::Ip(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 10)))
        );
    }

    #[test]
    fn extract_client_key_ignores_xff_by_default_and_for_untrusted_peers() {
        let default_proxies = TrustedProxySet::default();
        let mut req = axum::http::Request::builder()
            .header("x-forwarded-for", "203.0.113.50")
            .body(())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            40000,
        )));
        assert_eq!(
            extract_client_key(&req, &default_proxies),
            RateLimitClientKey::Ip(IpAddr::V4(Ipv4Addr::LOCALHOST))
        );

        let trusted = TrustedProxySet::new([
            IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)),
            "2001:db8:1::1".parse::<IpAddr>().unwrap(),
        ]);

        // Untrusted IPv4 peer attempting to spoof X-Forwarded-For is keyed strictly by peer IP.
        let mut untrusted_v4 = axum::http::Request::builder()
            .header("x-forwarded-for", "203.0.113.50, 10.0.0.1")
            .body(())
            .unwrap();
        untrusted_v4
            .extensions_mut()
            .insert(ConnectInfo(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::new(198, 51, 100, 5)),
                40001,
            )));
        assert_eq!(
            extract_client_key(&untrusted_v4, &trusted),
            RateLimitClientKey::Ip(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 5)))
        );

        // Untrusted IPv6 neighbor sharing a /64 with a trusted IPv6 proxy must NOT be trusted.
        let mut untrusted_v6_neighbor = axum::http::Request::builder()
            .header("x-forwarded-for", "203.0.113.50")
            .body(())
            .unwrap();
        untrusted_v6_neighbor
            .extensions_mut()
            .insert(ConnectInfo(SocketAddr::new(
                "2001:db8:1::2".parse::<IpAddr>().unwrap(),
                40002,
            )));
        assert_eq!(
            extract_client_key(&untrusted_v6_neighbor, &trusted),
            RateLimitClientKey::Ip("2001:db8:1::".parse::<IpAddr>().unwrap())
        );
    }

    #[test]
    fn extract_client_key_resolves_xff_right_to_left_for_trusted_proxies() {
        let proxy_a = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));
        let proxy_b_mapped: IpAddr = "::ffff:10.0.0.2".parse().unwrap();
        let proxy_b = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2));
        let trusted = TrustedProxySet::new([proxy_a, proxy_b_mapped]);

        let build_req = |peer: IpAddr, xff_headers: &[&[u8]]| {
            let mut builder = axum::http::Request::builder();
            for val in xff_headers {
                builder = builder.header("x-forwarded-for", HeaderValue::from_bytes(val).unwrap());
            }
            let mut req = builder.body(()).unwrap();
            req.extensions_mut()
                .insert(ConnectInfo(SocketAddr::new(peer, 44300)));
            req
        };

        // Single-hop trusted proxy with single client IP.
        let req = build_req(proxy_a, &[b"203.0.113.50"]);
        assert_eq!(
            extract_client_key(&req, &trusted),
            RateLimitClientKey::Ip("203.0.113.50".parse().unwrap())
        );

        // Single-hop trusted proxy ignores client-prepended spoofed leftmost IPs and garbage.
        let req = build_req(proxy_a, &[b"garbage, 198.51.100.99, 203.0.113.50"]);
        assert_eq!(
            extract_client_key(&req, &trusted),
            RateLimitClientKey::Ip("203.0.113.50".parse().unwrap())
        );

        // Dual-stack peer (::ffff:10.0.0.2) matches normalized proxy IP, and IPv4-mapped XFF
        // entries normalize to IPv4.
        let req = build_req(proxy_b_mapped, &[b"::ffff:203.0.113.50"]);
        assert_eq!(
            extract_client_key(&req, &trusted),
            RateLimitClientKey::Ip("203.0.113.50".parse().unwrap())
        );

        // Multi-hop single header: walks right-to-left skipping trusted proxies and stops at the
        // right-most untrusted IP, ignoring client-prepended spoofed leftmost IP.
        let req = build_req(proxy_b, &[b"198.51.100.99, 203.0.113.50, ::ffff:10.0.0.1"]);
        assert_eq!(
            extract_client_key(&req, &trusted),
            RateLimitClientKey::Ip("203.0.113.50".parse().unwrap())
        );

        // Multi-hop across multiple X-Forwarded-For headers (RFC 9110 order).
        let req = build_req(proxy_b, &[b"198.51.100.99, 203.0.113.50", b"10.0.0.1"]);
        assert_eq!(
            extract_client_key(&req, &trusted),
            RateLimitClientKey::Ip("203.0.113.50".parse().unwrap())
        );

        // Non-UTF8 client-spoofed leftmost header does not disrupt a valid rightmost proxy header.
        let req = build_req(proxy_b, &[b"\xff\xfe", b"203.0.113.50, 10.0.0.1"]);
        assert_eq!(
            extract_client_key(&req, &trusted),
            RateLimitClientKey::Ip("203.0.113.50".parse().unwrap())
        );

        // Absent, empty, trailing-comma, malformed rightmost hop, non-UTF8 rightmost header, or
        // all-trusted proxy chain fall back strictly to the normalized peer IP.
        let fallback_cases: &[&[&[u8]]] = &[
            &[],
            &[b""],
            &[b"203.0.113.50, "],
            &[b"198.51.100.99, unknown, 10.0.0.1"],
            &[b"203.0.113.50", b"\xff\xfe"],
            &[b"10.0.0.1, 10.0.0.2"],
        ];
        for xff_headers in fallback_cases {
            let req = build_req(proxy_b_mapped, xff_headers);
            assert_eq!(
                extract_client_key(&req, &trusted),
                RateLimitClientKey::Ip(proxy_b),
                "expected peer fallback for xff={xff_headers:?}"
            );
        }
    }

    #[test]
    fn ipv6_clients_bucket_by_64_prefix_while_preserving_loopback_and_ipv4_mapped() {
        let empty = TrustedProxySet::default();
        let req_with_peer = |ip: IpAddr| {
            let mut req = axum::http::Request::builder().body(()).unwrap();
            req.extensions_mut()
                .insert(ConnectInfo(SocketAddr::new(ip, 50000)));
            req
        };

        let same_64_a: IpAddr = "2001:db8:abcd:0012::1".parse().unwrap();
        let same_64_b: IpAddr = "2001:db8:abcd:0012:dead:beef:cafe:1234".parse().unwrap();
        let other_64: IpAddr = "2001:db8:abcd:0013::1".parse().unwrap();
        let expected_64_a: IpAddr = "2001:db8:abcd:0012::".parse().unwrap();
        let expected_64_b: IpAddr = "2001:db8:abcd:0013::".parse().unwrap();

        let key_a = extract_client_key(&req_with_peer(same_64_a), &empty);
        let key_b = extract_client_key(&req_with_peer(same_64_b), &empty);
        let key_other = extract_client_key(&req_with_peer(other_64), &empty);
        assert_eq!(key_a, RateLimitClientKey::Ip(expected_64_a));
        assert_eq!(key_a, key_b);
        assert_eq!(key_other, RateLimitClientKey::Ip(expected_64_b));
        assert_ne!(key_a, key_other);

        // Loopback ::1 stays distinct from non-loopback 0:0:0:0::/64 (e.g. ::2).
        let loopback_key =
            extract_client_key(&req_with_peer(IpAddr::V6(Ipv6Addr::LOCALHOST)), &empty);
        let zero_prefix_key =
            extract_client_key(&req_with_peer("0:0:0:0::2".parse().unwrap()), &empty);
        assert_eq!(
            loopback_key,
            RateLimitClientKey::Ip(IpAddr::V6(Ipv6Addr::LOCALHOST))
        );
        assert_eq!(
            zero_prefix_key,
            RateLimitClientKey::Ip(IpAddr::V6(Ipv6Addr::UNSPECIFIED))
        );
        assert_ne!(loopback_key, zero_prefix_key);

        // IPv4-mapped IPv6 normalizes to IPv4 first (not masked to ::/64).
        let mapped_key = extract_client_key(
            &req_with_peer("::ffff:198.51.100.42".parse().unwrap()),
            &empty,
        );
        assert_eq!(
            mapped_key,
            RateLimitClientKey::Ip(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 42)))
        );

        // Token-bucket enforcement: two addresses in the same /64 share one bucket (even when
        // passed directly to AuthRateLimiter::check_at), while another /64 and ::1 stay isolated.
        let limiter = AuthRateLimiter::with_config(2, Duration::from_secs(60), 16);
        let t0 = Instant::now();
        assert_eq!(
            limiter.check_at(RateLimitClientKey::Ip(same_64_a), t0),
            Ok(())
        );
        assert_eq!(
            limiter.check_at(RateLimitClientKey::Ip(same_64_b), t0),
            Ok(())
        );
        assert_eq!(
            limiter.check_at(
                RateLimitClientKey::Ip("2001:db8:abcd:0012:ffff::9".parse().unwrap()),
                t0,
            ),
            Err(60)
        );
        // Different /64 has its own full burst.
        assert_eq!(
            limiter.check_at(RateLimitClientKey::Ip(other_64), t0),
            Ok(())
        );
        assert_eq!(
            limiter.check_at(RateLimitClientKey::Ip(other_64), t0),
            Ok(())
        );
        assert_eq!(
            limiter.check_at(RateLimitClientKey::Ip(other_64), t0),
            Err(60)
        );
        // Loopback ::1 is distinct from ::2 (::/64).
        assert_eq!(
            limiter.check_at(RateLimitClientKey::Ip("0:0:0:0::2".parse().unwrap()), t0),
            Ok(())
        );
        assert_eq!(
            limiter.check_at(RateLimitClientKey::Ip("0:0:0:0::3".parse().unwrap()), t0),
            Ok(())
        );
        assert_eq!(
            limiter.check_at(RateLimitClientKey::Ip("0:0:0:0::4".parse().unwrap()), t0),
            Err(60)
        );
        assert_eq!(
            limiter.check_at(RateLimitClientKey::Ip(IpAddr::V6(Ipv6Addr::LOCALHOST)), t0),
            Ok(())
        );

        // Trusted proxy forwarding IPv6 addresses in the same /64 also collapses to one bucket.
        let trusted = TrustedProxySet::new([IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1))]);
        let mut xff_req_1 = axum::http::Request::builder()
            .header("x-forwarded-for", "2001:db8:abcd:0012::aaaa")
            .body(())
            .unwrap();
        xff_req_1
            .extensions_mut()
            .insert(ConnectInfo(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)),
                51000,
            )));
        let mut xff_req_2 = axum::http::Request::builder()
            .header("x-forwarded-for", "2001:db8:abcd:0012::bbbb")
            .body(())
            .unwrap();
        xff_req_2
            .extensions_mut()
            .insert(ConnectInfo(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)),
                51001,
            )));
        assert_eq!(
            extract_client_key(&xff_req_1, &trusted),
            extract_client_key(&xff_req_2, &trusted)
        );
    }

    #[test]
    fn rate_limited_endpoint_matcher_covers_expected_routes_and_methods() {
        assert!(is_rate_limited_auth_endpoint(
            &Method::GET,
            "/api/v1/auth/login"
        ));
        assert!(is_rate_limited_auth_endpoint(
            &Method::HEAD,
            "/api/v1/auth/login"
        ));
        assert!(is_rate_limited_auth_endpoint(
            &Method::GET,
            "/api/v1/auth/callback"
        ));
        assert!(is_rate_limited_auth_endpoint(
            &Method::HEAD,
            "/api/v1/auth/callback"
        ));
        assert!(is_rate_limited_auth_endpoint(
            &Method::POST,
            "/api/v1/auth/desktop/start"
        ));
        assert!(is_rate_limited_auth_endpoint(
            &Method::POST,
            "/api/v1/auth/desktop/exchange"
        ));
        assert!(is_rate_limited_auth_endpoint(
            &Method::POST,
            "/api/v1/hosts/link"
        ));

        assert!(!is_rate_limited_auth_endpoint(
            &Method::POST,
            "/api/v1/auth/callback"
        ));
        assert!(!is_rate_limited_auth_endpoint(
            &Method::OPTIONS,
            "/api/v1/auth/desktop/start"
        ));
        assert!(!is_rate_limited_auth_endpoint(
            &Method::GET,
            "/api/v1/auth/me"
        ));
        assert!(!is_rate_limited_auth_endpoint(&Method::GET, "/healthz"));
    }
}
