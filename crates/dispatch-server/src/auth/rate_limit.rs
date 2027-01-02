//! Lightweight, dependency-free per-client token-bucket rate limiter for unauthenticated
//! authentication and host-linking endpoints.

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Json;
use axum::extract::{ConnectInfo, Request, State};
use axum::http::header::{CACHE_CONTROL, PRAGMA, RETRY_AFTER};
use axum::http::{HeaderValue, Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};

use super::ErrorResponse;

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

/// Rate-limit bucket key derived from the peer socket address when available, with a safe
/// shared fallback for in-process `tower::ServiceExt::oneshot` requests without `ConnectInfo`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RateLimitClientKey {
    Ip(IpAddr),
    Fallback,
}

#[derive(Debug, Clone, Copy)]
struct BucketState {
    tokens: u32,
    last_refill: Instant,
}

/// Bounded in-memory token-bucket rate limiter keyed by [`RateLimitClientKey`].
#[derive(Debug)]
pub struct AuthRateLimiter {
    burst: u32,
    refill_interval: Duration,
    max_tracked_clients: usize,
    buckets: Mutex<HashMap<RateLimitClientKey, BucketState>>,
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
            buckets: Mutex::new(HashMap::new()),
        }
    }

    /// Attempts to consume one token for `key` at the current monotonic instant.
    ///
    /// Returns `Ok(())` if permitted, or `Err(retry_after_secs)` (always `>= 1`) when throttled.
    pub fn check(&self, key: RateLimitClientKey) -> Result<(), u64> {
        self.check_at(key, Instant::now())
    }

    pub(crate) fn check_at(&self, key: RateLimitClientKey, now: Instant) -> Result<(), u64> {
        let mut buckets = self.buckets.lock().unwrap_or_else(|e| e.into_inner());

        if !buckets.contains_key(&key) && buckets.len() >= self.max_tracked_clients {
            self.prune_idle(&mut buckets, now);
            if buckets.len() >= self.max_tracked_clients {
                return Err(self.soonest_full_refill_secs(&buckets, now));
            }
        }

        let entry = buckets.entry(key).or_insert(BucketState {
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
            let retry_after = remaining.as_secs() + u64::from(remaining.subsec_nanos() > 0);
            Err(retry_after.max(1))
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

    fn soonest_full_refill_secs(
        &self,
        buckets: &HashMap<RateLimitClientKey, BucketState>,
        now: Instant,
    ) -> u64 {
        let interval_nanos = self.refill_interval.as_nanos();
        let mut soonest = self.refill_interval.saturating_mul(self.burst);
        for state in buckets.values() {
            let elapsed = now.saturating_duration_since(state.last_refill);
            let refilled = (elapsed.as_nanos() / interval_nanos).min(u128::from(self.burst)) as u32;
            let current_tokens = state.tokens.saturating_add(refilled).min(self.burst);
            let missing = self.burst.saturating_sub(current_tokens);
            if missing == 0 {
                return 1;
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
            if wait_for_full < soonest {
                soonest = wait_for_full;
            }
        }
        let secs = soonest.as_secs() + u64::from(soonest.subsec_nanos() > 0);
        secs.max(1)
    }

    #[cfg(test)]
    pub(crate) fn tracked_clients(&self) -> usize {
        self.buckets.lock().unwrap_or_else(|e| e.into_inner()).len()
    }
}

pub(crate) fn is_rate_limited_auth_endpoint(method: &Method, path: &str) -> bool {
    match path {
        // Axum serves `HEAD` through `GET` handlers, so throttle both to prevent bypassing
        // `/api/v1/auth/login` limits with `HEAD` requests.
        "/api/v1/auth/login" => matches!(*method, Method::GET | Method::HEAD),
        "/api/v1/auth/desktop/start" | "/api/v1/auth/desktop/exchange" | "/api/v1/hosts/link" => {
            *method == Method::POST
        }
        _ => false,
    }
}

pub(crate) fn extract_client_key<B>(request: &axum::http::Request<B>) -> RateLimitClientKey {
    if let Some(ConnectInfo(addr)) = request.extensions().get::<ConnectInfo<SocketAddr>>() {
        // Canonicalize IPv4-mapped IPv6 addresses (`::ffff:a.b.c.d`) to IPv4 so dual-stack
        // sockets share a single bucket per peer IP.
        let ip = match addr.ip() {
            IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(IpAddr::V6(v6), IpAddr::V4),
            v4 => v4,
        };
        RateLimitClientKey::Ip(ip)
    } else {
        RateLimitClientKey::Fallback
    }
}

pub(crate) async fn auth_rate_limit_middleware(
    State(limiter): State<Arc<AuthRateLimiter>>,
    request: Request,
    next: Next,
) -> Response {
    if !is_rate_limited_auth_endpoint(request.method(), request.uri().path()) {
        return next.run(request).await;
    }

    let client_key = extract_client_key(&request);
    match limiter.check(client_key) {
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
    fn extract_client_key_normalizes_ipv4_mapped_ipv6_and_falls_back_safely() {
        let bare = axum::http::Request::builder().body(()).unwrap();
        assert_eq!(extract_client_key(&bare), RateLimitClientKey::Fallback);

        let v4_mapped = Ipv6Addr::new(0, 0, 0, 0, 0, 0xffff, 0xc633, 0x640a); // ::ffff:198.51.100.10
        let mut req = axum::http::Request::builder().body(()).unwrap();
        req.extensions_mut()
            .insert(ConnectInfo(SocketAddr::new(IpAddr::V6(v4_mapped), 54321)));
        assert_eq!(
            extract_client_key(&req),
            RateLimitClientKey::Ip(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 10)))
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
