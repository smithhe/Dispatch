use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::time::Duration;

/// Bounded exponential backoff configuration with configurable jitter ratio.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BackoffPolicy {
    pub initial: Duration,
    pub max: Duration,
    pub multiplier: f64,
    /// Fraction of the computed delay to apply as jitter in `[0.0, 1.0]`.
    /// For example, `0.25` varies the delay smoothly within `[0.75 * base, min(max, 1.25 * base)]`.
    pub jitter_ratio: f64,
}

impl Default for BackoffPolicy {
    fn default() -> Self {
        Self {
            initial: Duration::from_millis(500),
            max: Duration::from_secs(30),
            multiplier: 2.0,
            jitter_ratio: 0.25,
        }
    }
}

impl BackoffPolicy {
    pub fn validated(self) -> Self {
        let initial = self.initial.max(Duration::from_millis(1));
        let max = self.max.max(initial);
        let multiplier = if self.multiplier.is_finite() && self.multiplier >= 1.0 {
            self.multiplier
        } else {
            2.0
        };
        let jitter_ratio = if self.jitter_ratio.is_finite() {
            self.jitter_ratio.clamp(0.0, 1.0)
        } else {
            0.0
        };
        Self {
            initial,
            max,
            multiplier,
            jitter_ratio,
        }
    }
}

/// Stateful exponential backoff tracker with bounded growth and process-seeded jitter.
#[derive(Debug, Clone)]
pub struct BackoffState {
    policy: BackoffPolicy,
    attempt: u32,
    entropy: u64,
}

impl BackoffState {
    pub fn new(policy: BackoffPolicy) -> Self {
        let state = RandomState::new();
        let mut hasher = state.build_hasher();
        hasher.write_u64(0x9e37_79b9_7f4a_7c15);
        Self {
            policy: policy.validated(),
            attempt: 0,
            entropy: hasher.finish(),
        }
    }

    pub const fn attempt(&self) -> u32 {
        self.attempt
    }

    pub const fn reset(&mut self) {
        self.attempt = 0;
    }

    /// Computes the next bounded delay with randomized jitter and advances the attempt counter.
    pub fn next_delay(&mut self) -> Duration {
        let unit = self.next_unit_f64();
        self.next_delay_with_unit_random(unit)
    }

    /// Deterministic variant of [`Self::next_delay`] accepting `unit` in `[0.0, 1.0]`.
    pub fn next_delay_with_unit_random(&mut self, unit: f64) -> Duration {
        let exponent = i32::try_from(self.attempt.min(31)).unwrap_or(31);
        self.attempt = self.attempt.saturating_add(1);

        let initial_secs = self.policy.initial.as_secs_f64();
        let max_secs = self.policy.max.as_secs_f64();
        let raw_base = initial_secs * self.policy.multiplier.powi(exponent);
        let base_secs = if raw_base.is_finite() {
            raw_base.min(max_secs)
        } else {
            max_secs
        };

        let clamped_unit = if unit.is_finite() {
            unit.clamp(0.0, 1.0)
        } else {
            0.5
        };

        // Map [0.0, 1.0] into [-jitter_ratio, +jitter_ratio].
        let offset = (clamped_unit * 2.0 - 1.0) * self.policy.jitter_ratio;
        let jittered = (base_secs * (1.0 + offset)).clamp(0.001, max_secs);
        Duration::from_secs_f64(jittered)
    }

    fn next_unit_f64(&mut self) -> f64 {
        // SplitMix64 step seeded from RandomState (no unsafe, no extra crate dependency).
        self.entropy = self.entropy.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.entropy;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^= z >> 31;
        // Use top 53 bits for uniform IEEE-754 f64 in [0.0, 1.0).
        ((z >> 11) as f64) / ((1_u64 << 53) as f64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exponential_growth_is_bounded_and_resettable() {
        let policy = BackoffPolicy {
            initial: Duration::from_millis(100),
            max: Duration::from_millis(500),
            multiplier: 2.0,
            jitter_ratio: 0.0,
        };
        let mut state = BackoffState::new(policy);

        assert_eq!(
            state.next_delay_with_unit_random(0.5),
            Duration::from_millis(100)
        );
        assert_eq!(
            state.next_delay_with_unit_random(0.5),
            Duration::from_millis(200)
        );
        assert_eq!(
            state.next_delay_with_unit_random(0.5),
            Duration::from_millis(400)
        );
        assert_eq!(
            state.next_delay_with_unit_random(0.5),
            Duration::from_millis(500)
        );
        assert_eq!(
            state.next_delay_with_unit_random(0.5),
            Duration::from_millis(500)
        );

        state.reset();
        assert_eq!(state.attempt(), 0);
        assert_eq!(
            state.next_delay_with_unit_random(0.5),
            Duration::from_millis(100)
        );
    }

    #[test]
    fn jitter_stays_within_expected_bounds_and_never_exceeds_max() {
        let policy = BackoffPolicy {
            initial: Duration::from_millis(1_000),
            max: Duration::from_millis(2_000),
            multiplier: 2.0,
            jitter_ratio: 0.25,
        };
        let mut low = BackoffState::new(policy);
        let mut high = BackoffState::new(policy);

        assert_eq!(
            low.next_delay_with_unit_random(0.0),
            Duration::from_millis(750)
        );
        assert_eq!(
            high.next_delay_with_unit_random(1.0),
            Duration::from_millis(1_250)
        );

        // At ceiling, positive jitter must still respect max.
        assert_eq!(
            high.next_delay_with_unit_random(1.0),
            Duration::from_millis(2_000)
        );
    }
}
