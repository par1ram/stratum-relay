//! Per-pool admission for work that can produce an upstream TCP connection.
use std::{
    collections::VecDeque,
    error::Error,
    fmt,
    sync::{Mutex, OnceLock, atomic::AtomicUsize},
    time::{Duration, Instant},
};

use anyhow::{Result, ensure};
use serde::Deserialize;
use tokio::sync::{Semaphore, SemaphorePermit};

#[derive(Clone, Copy, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DialLimits {
    pub per_second: u32,
    pub burst: u32,
    pub max_in_flight: usize,
}

impl Default for DialLimits {
    fn default() -> Self {
        Self {
            per_second: 2,
            burst: 4,
            max_in_flight: 4,
        }
    }
}

impl DialLimits {
    pub(crate) fn validate(self) -> Result<()> {
        ensure!(
            (1..=65_536).contains(&self.per_second),
            "upstream_dials.per_second must be in 1..=65536"
        );
        ensure!(
            (1..=65_536).contains(&self.burst),
            "upstream_dials.burst must be in 1..=65536"
        );
        ensure!(
            (1..=65_536).contains(&self.max_in_flight),
            "upstream_dials.max_in_flight must be in 1..=65536"
        );
        Ok(())
    }
}

#[derive(Debug)]
pub(crate) struct DialDeferred(pub &'static str);

impl fmt::Display for DialDeferred {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}
impl Error for DialDeferred {}

use crate::admission_kernel::{TOKEN, refill};

pub(crate) struct TokenBucket {
    last: Instant,
    credit: u128,
    limit: DialLimits,
}

impl TokenBucket {
    pub(crate) fn new(limit: DialLimits, now: Instant) -> Self {
        Self {
            last: now,
            credit: u128::from(limit.burst) * TOKEN,
            limit,
        }
    }

    pub(crate) fn empty(limit: DialLimits, now: Instant) -> Self {
        Self {
            last: now,
            credit: 0,
            limit,
        }
    }

    fn refill_to(&mut self, now: Instant) {
        if let Some(elapsed) = now.checked_duration_since(self.last) {
            self.credit = refill(
                self.limit.burst.into(),
                self.limit.per_second.into(),
                elapsed.as_nanos(),
                self.credit,
            );
            self.last = now;
        }
    }

    pub(crate) fn try_take(&mut self, now: Instant) -> bool {
        self.refill_to(now);
        if self.credit < TOKEN {
            return false;
        }
        self.credit -= TOKEN;
        true
    }
}

/// A fleet grant can start a dial at any time up to its dispatch deadline.
/// Hold its token until that deadline so variable delivery delays across
/// replicas cannot spend both a token and its replenishment in one burst.
pub(crate) struct FleetDialBudget {
    bucket: TokenBucket,
    deadlines: VecDeque<Instant>,
    dispatch_window: Duration,
}

impl FleetDialBudget {
    pub(crate) fn empty(limits: DialLimits, boot: Instant, dispatch_window: Duration) -> Self {
        Self {
            // A previous authority may have issued a grant immediately before
            // this boot. Only elapsed time after its last possible start earns
            // fresh tokens in the replacement process.
            bucket: TokenBucket::empty(limits, boot + dispatch_window),
            deadlines: VecDeque::new(),
            dispatch_window,
        }
    }

    pub(crate) fn try_grant(&mut self, now: Instant) -> bool {
        while let Some(&due) = self.deadlines.front() {
            if due > now {
                break;
            }
            if !self.bucket.try_take(due) {
                return false;
            }
            self.deadlines.pop_front();
        }
        self.bucket.refill_to(now);
        // All reservations have the same dispatch window. Serialized requests
        // append deadlines in order; their number is bounded by the burst.
        let tokens = self.bucket.credit / TOKEN;
        if tokens <= self.deadlines.len() as u128 {
            return false;
        }
        self.deadlines.push_back(now + self.dispatch_window);
        true
    }
}

#[derive(Clone, Copy, Default)]
pub struct DialStats {
    pub physical_attempts: u64,
    pub local_refusals: u64,
    pub cluster_refusals: u64,
}

struct Counters {
    reservations: TokenBucket,
    preflight: TokenBucket,
    starts: TokenBucket,
    stats: DialStats,
}

pub(crate) struct PoolDials {
    reservation_slots: Semaphore,
    slots: Semaphore,
    counters: Mutex<Counters>,
    pub(crate) next_peer: AtomicUsize,
}

impl PoolDials {
    fn new(limits: DialLimits) -> Self {
        let now = Instant::now();
        Self {
            reservation_slots: Semaphore::new(limits.max_in_flight),
            slots: Semaphore::new(limits.max_in_flight),
            next_peer: AtomicUsize::new(0),
            counters: Mutex::new(Counters {
                reservations: TokenBucket::new(limits, now),
                preflight: TokenBucket::new(limits, now),
                starts: TokenBucket::new(limits, now),
                stats: DialStats::default(),
            }),
        }
    }

    // Admission may reject a route before connect_pool() runs. Bound those
    // RPCs independently so an exhausted fleet cannot overwhelm its authority.
    pub(crate) fn enter_reservation(&self) -> Result<SemaphorePermit<'_>, DialDeferred> {
        let slot = self.reservation_slots.try_acquire();
        let mut counters = self.counters.lock().unwrap();
        if let Ok(permit) = slot
            && counters.reservations.try_take(Instant::now())
        {
            return Ok(permit);
        }
        counters.stats.local_refusals = counters.stats.local_refusals.saturating_add(1);
        Err(DialDeferred("pool route request budget exhausted"))
    }

    pub(crate) fn enter(&self) -> Result<SemaphorePermit<'_>, DialDeferred> {
        let slot = self.slots.try_acquire().map_err(|_| {
            let mut counters = self.counters.lock().unwrap();
            counters.stats.local_refusals = counters.stats.local_refusals.saturating_add(1);
            DialDeferred("pool connection attempts already in flight")
        })?;
        self.preflight()?;
        Ok(slot)
    }

    // Bound DNS lookups and coordinator requests even if no socket ever opens.
    pub(crate) fn preflight(&self) -> Result<(), DialDeferred> {
        let mut counters = self.counters.lock().unwrap();
        if counters.preflight.try_take(Instant::now()) {
            return Ok(());
        }
        counters.stats.local_refusals = counters.stats.local_refusals.saturating_add(1);
        Err(DialDeferred("pool connection request rate exhausted"))
    }

    // Recheck at the actual socket boundary. Variable DNS and RPC delays can
    // bunch up requests which passed preflight at widely separated instants.
    pub(crate) fn start_tcp(&self, latest_start: Option<Instant>) -> Result<(), DialDeferred> {
        let mut counters = self.counters.lock().unwrap();
        let now = Instant::now();
        if latest_start.is_some_and(|end| now >= end) {
            counters.stats.cluster_refusals = counters.stats.cluster_refusals.saturating_add(1);
            return Err(DialDeferred("pool dial grant expired before TCP start"));
        }
        if !counters.starts.try_take(now) {
            counters.stats.local_refusals = counters.stats.local_refusals.saturating_add(1);
            return Err(DialDeferred("pool TCP connection rate exhausted"));
        }
        counters.stats.physical_attempts = counters.stats.physical_attempts.saturating_add(1);
        Ok(())
    }

    pub(crate) fn cluster_refused(&self) {
        let mut counters = self.counters.lock().unwrap();
        counters.stats.cluster_refusals = counters.stats.cluster_refusals.saturating_add(1);
    }

    fn stats(&self) -> DialStats {
        self.counters.lock().unwrap().stats
    }
}

/// One runtime per loaded configuration. Every miner on the relay shares it
/// through its Arc<Config>. A new relay built from a cloned configuration has
/// its own process-local counters and still consults the shared coordinator.
#[derive(Default)]
pub struct DialState(OnceLock<Vec<PoolDials>>);

impl Clone for DialState {
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl DialState {
    pub(crate) fn pool(&self, pool: usize, n: usize, limits: DialLimits) -> &PoolDials {
        &self
            .0
            .get_or_init(|| (0..n).map(|_| PoolDials::new(limits)).collect())[pool]
    }

    pub(crate) fn stats(&self, pool: usize) -> DialStats {
        self.0
            .get()
            .and_then(|pools| pools.get(pool))
            .map_or_else(DialStats::default, PoolDials::stats)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn fractional_refill_preserves_the_bound_in_every_subinterval() {
        let limits = DialLimits {
            per_second: 3,
            burst: 2,
            max_in_flight: 1,
        };
        let start = Instant::now();
        let mut bucket = TokenBucket::new(limits, start);
        let mut admitted = Vec::new();
        for millis in [
            0, 0, 0, 100, 333, 334, 400, 666, 667, 2600, 2600, 2600, 3300,
        ] {
            let elapsed = Duration::from_millis(millis);
            if bucket.try_take(start + elapsed) {
                admitted.push(millis);
            }
        }
        assert_eq!(admitted, [0, 0, 334, 667, 2600, 2600, 3300]);
        for (i, &first) in admitted.iter().enumerate() {
            for (j, &last) in admitted.iter().enumerate().skip(i) {
                let maximum =
                    u64::from(limits.burst) + (last - first) * u64::from(limits.per_second) / 1000;
                assert!((j - i + 1) as u64 <= maximum);
            }
        }
    }

    #[test]
    fn delayed_and_reordered_starts_obey_the_bucket_in_every_window() {
        let limits = DialLimits {
            per_second: 10,
            burst: 2,
            max_in_flight: 8,
        };
        let boot = Instant::now();
        let origin = boot + Duration::from_secs(8);
        let window_ms = 250;
        let mut budget = FleetDialBudget::empty(limits, boot, Duration::from_millis(window_ms));
        let issues: Vec<u64> = [
            0, 50, 100, 150, 249, 250, 300, 349, 350, 380, 449, 450, 700, 721, 739, 800, 950, 951,
            1100, 1400,
        ]
        .into_iter()
        .filter(|&t| budget.try_grant(origin + Duration::from_millis(t)))
        .collect();
        assert_eq!(&issues[..3], &[0, 50, 350]);
        assert!(issues[0] + window_ms > issues[1]); // the second can start before the first
        // For each interval count every grant that could start inside it,
        // including interior delivery times and simultaneous arrivals. The
        // worst count changes only when a grant or its expiry crosses an edge.
        let mut edges: Vec<_> = issues.iter().flat_map(|&t| [t, t + window_ms]).collect();
        edges.sort_unstable();
        edges.dedup();
        for (i, &first) in edges.iter().enumerate() {
            for &last in &edges[i..] {
                let possible = issues
                    .iter()
                    .filter(|&&t| t <= last && t + window_ms >= first)
                    .count() as u64;
                let maximum =
                    u64::from(limits.burst) + (last - first) * u64::from(limits.per_second) / 1000;
                assert!(
                    possible <= maximum,
                    "{possible} starts in {first}..{last}, maximum {maximum}"
                );
            }
        }
    }

    #[test]
    fn in_flight_limit_releases_on_drop_and_a_failed_slot_does_not_spend_rate_credit() {
        let guard = PoolDials::new(DialLimits {
            per_second: 1,
            burst: 2,
            max_in_flight: 1,
        });
        let slot = guard.enter().unwrap();
        assert!(guard.enter().is_err());
        drop(slot);
        drop(guard.enter().unwrap());
        assert!(guard.enter().is_err());
        assert_eq!(guard.stats().local_refusals, 2);
    }

    #[test]
    fn physical_start_gate_holds_back_bunched_preflight_completions() {
        let guard = PoolDials::new(DialLimits {
            per_second: 1,
            burst: 1,
            max_in_flight: 10,
        });
        guard.start_tcp(None).unwrap();
        assert!(guard.start_tcp(None).is_err());
        assert_eq!(guard.stats().physical_attempts, 1);
    }
}
