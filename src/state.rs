use std::{
    collections::BTreeMap,
    fmt,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use tokio::sync::mpsc;

use crate::{config::Config, rpc};

const WORK_AT_DIFFICULTY_ONE: f64 = 4_294_967_296.0;

#[derive(Default)]
struct Circuit {
    generation: u64,
    consecutive: u32,
    total: u64,
    /// Set while open and while a half-open probe owns admission.
    reopen_at: Option<Instant>,
    testing: bool,
}

impl Circuit {
    fn status(&self, now: Instant) -> &'static str {
        match (self.testing, self.reopen_at) {
            (true, _) => "half-open",
            (_, Some(at)) if at > now => "open",
            (_, Some(_)) => "probe-ready",
            _ => "closed",
        }
    }

    fn admit(&mut self, now: Instant) -> Option<u64> {
        if self.testing || self.reopen_at.is_some_and(|at| at > now) {
            return None;
        }
        self.testing = self.reopen_at.is_some();
        Some(self.generation)
    }

    fn success(&mut self, generation: u64) {
        if self.generation == generation {
            self.testing = false;
            self.reopen_at = None;
            self.consecutive = 0;
        }
    }

    fn failure(&mut self, generation: u64, now: Instant, cfg: &Config) {
        self.total = self.total.saturating_add(1);
        if self.generation != generation {
            return;
        }
        self.consecutive = self.consecutive.saturating_add(1);
        if self.testing || self.consecutive >= cfg.circuit_failures {
            self.generation += 1;
            self.testing = false;
            self.reopen_at = Some(now + Duration::from_secs(cfg.circuit_reset_secs));
        }
    }

    fn cancel(&mut self, generation: u64) {
        if generation == self.generation && self.testing {
            self.testing = false;
            self.generation += 1;
        }
    }
}

/// Exponentially weighted accepted work, smoothed in two stages. Each stage
/// has time constant tau/2; the mean age of the combined estimate is tau.
/// A share contributes gradually, reducing phase bias when picking a miner.
struct Rate {
    input_hps: f64,
    smoothed_hps: f64,
    updated: Instant,
}

impl Rate {
    fn new(now: Instant) -> Self {
        Self {
            input_hps: 0.0,
            smoothed_hps: 0.0,
            updated: now,
        }
    }

    fn decayed(&self, now: Instant, tau: u64) -> (f64, f64) {
        let age = 2.0 * now.duration_since(self.updated).as_secs_f64() / tau as f64;
        let decay = (-age).exp();
        (
            self.input_hps * decay,
            self.smoothed_hps * decay + self.input_hps * (age * decay),
        )
    }

    fn read(&self, now: Instant, tau: u64) -> f64 {
        self.decayed(now, tau).1
    }

    fn observe(&mut self, now: Instant, difficulty: f64, tau: u64) {
        let impulse = (difficulty * WORK_AT_DIFFICULTY_ONE) / (tau as f64 / 2.0);
        let (input, smoothed) = self.decayed(now, tau);
        let next = input + impulse;
        if next.is_finite() && smoothed.is_finite() && impulse > 0.0 {
            self.input_hps = next;
            self.smoothed_hps = smoothed;
            self.updated = now;
        }
    }
}

/// A fleet report selects a given session at most once. Local control uses
/// a separate sequence space so retries at the same epoch stay distinguishable.
#[derive(Clone, Copy)]
pub(crate) struct HandoffId {
    owner: [u8; 16],
    sequence: u64,
    session: u64,
    local: bool,
}
impl HandoffId {
    pub(crate) fn fleet(owner: [u8; 16], sequence: u64, session: u64) -> Self {
        Self {
            owner,
            sequence,
            session,
            local: false,
        }
    }
}
impl fmt::Display for HandoffId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let origin = if self.local { "local" } else { "fleet" };
        write!(
            f,
            "{}-{origin}-{}-{}",
            hex::encode(self.owner),
            self.sequence,
            self.session
        )
    }
}

#[derive(Clone, Copy)]
struct PendingHandoff {
    id: HandoffId,
    target: usize,
    queued_at: Instant,
}

struct Observed {
    pool: Option<usize>,
    epoch: u64,
    next_auto_move: Instant,
    pending: Option<PendingHandoff>,
    awaiting_first_share: Option<HandoffId>,
    rate: Rate,
    accepted: u64,
    rejected: u64,
}

struct Slot {
    ceiling: Option<u64>,
    id: u64,
    source: String,
    native_v2: bool,
    moves: mpsc::Sender<MoveRequest>,
    observed: Mutex<Observed>,
}

const LATENCY_MICROS: [u64; 16] = [
    100,
    500,
    1000,
    5000,
    10_000,
    25_000,
    50_000,
    100_000,
    250_000,
    500_000,
    1_000_000,
    2_500_000,
    5_000_000,
    10_000_000,
    30_000_000,
    120_000_000,
];

/// One disjoint bucket changes per sample. Construct cumulative counts when scraped.
#[derive(Default)]
struct Latency {
    bins: [u64; LATENCY_MICROS.len() + 1],
    sum: Duration,
}
impl Latency {
    fn observe(&mut self, value: Duration) {
        let i = LATENCY_MICROS.partition_point(|&us| Duration::from_micros(us) < value);
        self.bins[i] = self.bins[i].saturating_add(1);
        self.sum = self.sum.saturating_add(value);
    }
    fn snapshot(&self) -> rpc::DurationHistogram {
        let mut count = 0u64;
        let buckets = LATENCY_MICROS
            .iter()
            .zip(self.bins)
            .map(|(&upper_micros, n)| {
                count = count.saturating_add(n);
                rpc::DurationBucket {
                    upper_micros,
                    cumulative_count: count,
                }
            })
            .collect();
        rpc::DurationHistogram {
            buckets,
            count: count.saturating_add(self.bins[LATENCY_MICROS.len()]),
            sum_seconds: self.sum.as_secs_f64(),
        }
    }
}

#[derive(Default)]
struct PoolCounters {
    unresolved_submits: Arc<AtomicU64>,
    v1_submit_response: Mutex<Latency>,
    handoff_activation: Mutex<Latency>,
    handoffs_completed: AtomicU64,
    handoffs_abandoned: AtomicU64,
    accepted: AtomicU64,
    rejected: AtomicU64,
}

pub struct Registry {
    pub config: Arc<Config>,
    next_id: AtomicU64,
    local_decision: AtomicU64,
    sessions: Mutex<BTreeMap<u64, Arc<Slot>>>,
    circuits: Vec<Mutex<Circuit>>,
    pool_counters: Vec<PoolCounters>,
}

#[derive(Debug)]
pub struct MoveRequest {
    pub pool: usize,
    pub expected_epoch: u64,
}

#[derive(Debug)]
pub enum MoveError {
    InvalidExchange,
    UnknownSession,
    UnknownPool,
    Stale,
    Busy,
    Unavailable,
    NativeChannel,
}

pub struct SessionHandle {
    pub id: u64,
    pub initial_pool: usize,
    pub config: Arc<Config>,
    pub moves: mpsc::Receiver<MoveRequest>,
    registry: Arc<Registry>,
    slot: Arc<Slot>,
    /// Generation of each admission. Late results cannot close an open circuit.
    admissions: Mutex<Vec<Option<u64>>>,
}

impl Registry {
    pub fn new(config: Config) -> Arc<Self> {
        Arc::new(Self {
            circuits: (0..config.pools.len()).map(|_| Mutex::default()).collect(),
            pool_counters: (0..config.pools.len())
                .map(|_| PoolCounters::default())
                .collect(),
            config: Arc::new(config),
            sessions: Mutex::default(),
            next_id: AtomicU64::new(rand::random()),
            local_decision: AtomicU64::new(1),
        })
    }

    pub fn register(self: &Arc<Self>, source: &str, initial_pool: usize) -> Option<SessionHandle> {
        let mut sessions = self.sessions.lock().unwrap();
        if sessions.len() >= self.config.max_sessions {
            return None;
        }
        let now = Instant::now();
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::channel(1);
        let slot = Arc::new(Slot {
            ceiling: self
                .config
                .inlets
                .iter()
                .find(|i| i.name == source)
                .and_then(|i| i.session_ceiling_hps),
            id,
            source: source.to_owned(),
            native_v2: self
                .config
                .inlets
                .iter()
                .any(|i| i.name == source && i.protocol == crate::config::Protocol::V2),
            moves: tx,
            observed: Mutex::new(Observed {
                pool: None,
                epoch: 0,
                next_auto_move: now + Duration::from_secs(self.config.ewma_secs),
                pending: None,
                awaiting_first_share: None,
                rate: Rate::new(now),
                accepted: 0,
                rejected: 0,
            }),
        });
        sessions.insert(id, slot.clone());
        Some(SessionHandle {
            id,
            initial_pool,
            moves: rx,
            registry: self.clone(),
            slot,
            config: self.config.clone(),
            admissions: Mutex::new(vec![None; self.circuits.len()]),
        })
    }

    pub fn snapshot(&self) -> rpc::Telemetry {
        let slots: Vec<_> = self.sessions.lock().unwrap().values().cloned().collect();
        let mut totals = vec![(0.0, 0); self.circuits.len()];
        let sessions = slots
            .into_iter()
            .map(|slot| {
                let s = slot.observed.lock().unwrap();
                let now = Instant::now();
                let rate_hps = s.rate.read(now, self.config.ewma_secs);
                if let Some(pool) = s.pool {
                    totals[pool].0 += rate_hps;
                    totals[pool].1 += 1;
                }
                rpc::Session {
                    id: slot.id,
                    source: slot.source.clone(),
                    session_ceiling_hps: slot.ceiling,
                    protocol: if slot.native_v2 { "v2" } else { "v1" }.into(),
                    pool: s
                        .pool
                        .map(|i| self.config.pools[i].name.clone())
                        .unwrap_or_default(),
                    epoch: s.epoch,
                    rate_hps,
                    accepted: s.accepted,
                    rejected: s.rejected,
                    move_pending: s.pending.is_some(),
                    pending_pool: s
                        .pending
                        .map(|pending| self.config.pools[pending.target].name.clone())
                        .unwrap_or_default(),
                    movable: !slot.native_v2
                        && s.pool.is_some()
                        && s.pending.is_none()
                        && now >= s.next_auto_move
                        && s.accepted >= self.config.min_samples,
                }
            })
            .collect();

        let pools = self
            .config
            .pools
            .iter()
            .zip(&self.circuits)
            .zip(totals)
            .zip(&self.pool_counters)
            .enumerate()
            .map(|(i, (((pool, circuit), (rate_hps, sessions)), shares))| {
                let dials = self.config.dial_stats(i);
                let c = circuit.lock().unwrap();
                rpc::Pool {
                    name: pool.name.clone(),
                    protocol: if pool.sv2_authority.is_some() {
                        "v2"
                    } else {
                        "v1"
                    }
                    .into(),
                    circuit: c.status(Instant::now()).to_owned(),
                    target_hps: pool.target_hps.as_ref().map(|t| t.whole() as f64),
                    failures: c.total,
                    v1_submit_response: pool
                        .sv2_authority
                        .is_none()
                        .then(|| shares.v1_submit_response.lock().unwrap().snapshot()),
                    handoff_activation: Some(shares.handoff_activation.lock().unwrap().snapshot()),
                    handoffs_completed: shares.handoffs_completed.load(Ordering::Relaxed),
                    handoffs_abandoned: shares.handoffs_abandoned.load(Ordering::Relaxed),
                    accepted_shares: shares.accepted.load(Ordering::Relaxed),
                    unresolved_submits: shares.unresolved_submits.load(Ordering::Relaxed),
                    rejected_shares: shares.rejected.load(Ordering::Relaxed),
                    admission: self.config.admission_state.status(&self.config, i),
                    tcp_dial_attempts: dials.physical_attempts,
                    local_dial_refusals: dials.local_refusals,
                    cluster_dial_refusals: dials.cluster_refusals,
                    rate_hps,
                    sessions,
                }
            })
            .collect();
        rpc::Telemetry {
            sessions,
            pools,
            tolerance_hps: self.config.tolerance_hps,
            min_samples: self.config.min_samples,
        }
    }

    fn slot(&self, id: u64) -> Result<Arc<Slot>, MoveError> {
        self.sessions
            .lock()
            .unwrap()
            .get(&id)
            .cloned()
            .ok_or(MoveError::UnknownSession)
    }

    fn destination(&self, s: &Observed, cmd: &rpc::MoveCommand) -> Result<usize, MoveError> {
        let target = self
            .config
            .pool_index(&cmd.pool)
            .ok_or(MoveError::UnknownPool)?;
        if s.epoch != cmd.expected_epoch || s.pool.is_none() {
            return Err(MoveError::Stale);
        }
        if s.pending.is_some() {
            return Err(MoveError::Busy);
        }
        if s.pool != Some(target)
            && !matches!(
                self.circuits[target].lock().unwrap().status(Instant::now()),
                "closed" | "probe-ready"
            )
        {
            return Err(MoveError::Unavailable);
        }
        Ok(target)
    }

    fn handoff_id(&self, session: u64, report: Option<u64>) -> HandoffId {
        let owner = self.config.admission_state.owner();
        match report {
            Some(sequence) => HandoffId::fleet(owner, sequence, session),
            None => HandoffId {
                owner,
                sequence: self.local_decision.fetch_add(1, Ordering::Relaxed),
                session,
                local: true,
            },
        }
    }

    pub fn queue_move(&self, cmd: &rpc::MoveCommand) -> Result<&'static str, MoveError> {
        self.admit_move(cmd, None)
    }

    fn admit_move(
        &self,
        cmd: &rpc::MoveCommand,
        report: Option<u64>,
    ) -> Result<&'static str, MoveError> {
        let slot = self.slot(cmd.session_id)?;
        let mut s = slot.observed.lock().unwrap();
        let target = self.destination(&s, cmd)?;
        if s.pool == Some(target) {
            return Ok("already-routed");
        }
        if slot.native_v2 {
            return Err(MoveError::NativeChannel);
        }
        slot.moves
            .try_send(MoveRequest {
                pool: target,
                expected_epoch: s.epoch,
            })
            .map_err(|_| MoveError::Busy)?;
        s.pending = Some(self.pending(cmd, target, report, Instant::now()));
        Ok("queued")
    }

    fn pending(
        &self,
        cmd: &rpc::MoveCommand,
        target: usize,
        report: Option<u64>,
        queued_at: Instant,
    ) -> PendingHandoff {
        let id = self.handoff_id(cmd.session_id, report);
        tracing::info!(handoff_id=%id,stage="admitted",session=cmd.session_id,expected_epoch=cmd.expected_epoch,pool=%cmd.pool,"handoff");
        PendingHandoff {
            id,
            target,
            queued_at,
        }
    }

    pub(crate) fn cluster_action(
        &self,
        pair: &rpc::ExchangeCommand,
        sequence: u64,
    ) -> Result<&'static str, MoveError> {
        match (&pair.first, &pair.second) {
            (Some(cmd), None) => self.admit_move(cmd, Some(sequence)),
            (Some(_), Some(_)) => self.admit_exchange(pair, Some(sequence)),
            _ => Err(MoveError::InvalidExchange),
        }
    }

    pub fn queue_exchange(&self, cmd: &rpc::ExchangeCommand) -> Result<&'static str, MoveError> {
        self.admit_exchange(cmd, None)
    }

    fn admit_exchange(
        &self,
        cmd: &rpc::ExchangeCommand,
        report: Option<u64>,
    ) -> Result<&'static str, MoveError> {
        let (Some(a), Some(b)) = (&cmd.first, &cmd.second) else {
            return Err(MoveError::InvalidExchange);
        };
        if a.session_id == b.session_id {
            return Err(MoveError::InvalidExchange);
        }
        let (a, b) = if a.session_id < b.session_id {
            (a, b)
        } else {
            (b, a)
        };
        let left = self.slot(a.session_id)?;
        let right = self.slot(b.session_id)?;
        if left.native_v2 || right.native_v2 {
            return Err(MoveError::NativeChannel);
        }
        // Ascending lock order for competing exchanges. Reserve both mailboxes
        // before publishing either half; a stale peer cannot queue a lone move.
        let mut l = left.observed.lock().unwrap();
        let mut r = right.observed.lock().unwrap();
        let to = self.destination(&l, a)?;
        let from = self.destination(&r, b)?;
        if to == from || r.pool != Some(to) || l.pool != Some(from) {
            return Err(MoveError::InvalidExchange);
        }
        let first = left.moves.try_reserve().map_err(|_| MoveError::Busy)?;
        let second = right.moves.try_reserve().map_err(|_| MoveError::Busy)?;
        let queued_at = Instant::now();
        l.pending = Some(self.pending(a, to, report, queued_at));
        r.pending = Some(self.pending(b, from, report, queued_at));
        first.send(MoveRequest {
            pool: to,
            expected_epoch: l.epoch,
        });
        second.send(MoveRequest {
            pool: from,
            expected_epoch: r.epoch,
        });
        Ok("queued")
    }
}

impl SessionHandle {
    pub(crate) fn inlet(&self) -> &str {
        &self.slot.source
    }
    pub fn route(&self, pool: usize) -> u64 {
        let mut s = self.slot.observed.lock().unwrap();
        s.epoch += 1;
        if s.epoch > 1 {
            s.next_auto_move = Instant::now() + Duration::from_secs(self.config.move_cooldown_secs);
        }
        let activated = s.pending.filter(|p| p.target == pool);
        // Any route change retires the previous ACK milestone.
        s.awaiting_first_share = activated.map(|p| p.id);
        if let Some(pending) = activated {
            tracing::info!(handoff_id=%pending.id,stage="activated",session=self.id,pool=%self.config.pools[pool].name,epoch=s.epoch,"handoff");
            self.registry.pool_counters[pool]
                .handoff_activation
                .lock()
                .unwrap()
                .observe(pending.queued_at.elapsed());
        } else {
            tracing::info!(session=self.id, pool=%self.config.pools[pool].name, epoch=s.epoch, "route active");
        }
        s.pool = Some(pool);
        s.epoch
    }

    pub fn offline(&mut self) {
        let mut s = self.slot.observed.lock().unwrap();
        self.finish_handoff(&mut s);
        s.pool = None;
        s.awaiting_first_share = None;
        // A queued command refers to the failed epoch. Drain it under the
        // admission lock before another epoch is allowed to receive commands.
        let _ = self.moves.try_recv();
    }

    fn finish_handoff(&self, s: &mut Observed) {
        if let Some(pending) = s.pending.take() {
            let target = pending.target;
            let counts = &self.registry.pool_counters[target];
            let completed = s.pool == Some(target);
            let counter = if completed {
                &counts.handoffs_completed
            } else {
                &counts.handoffs_abandoned
            };
            counter.fetch_add(1, Ordering::Relaxed);
            if !completed {
                tracing::info!(handoff_id=%pending.id,stage="abandoned",session=self.id,epoch=s.epoch,pool=%self.config.pools[target].name,"handoff");
            }
        }
    }
    pub fn move_done(&self) {
        let mut s = self.slot.observed.lock().unwrap();
        self.finish_handoff(&mut s);
        s.next_auto_move = Instant::now() + Duration::from_secs(self.config.move_cooldown_secs);
    }

    pub(crate) fn v1_submit_response(&self, pool: usize, elapsed: Duration) {
        self.registry.pool_counters[pool]
            .v1_submit_response
            .lock()
            .unwrap()
            .observe(elapsed);
    }

    pub fn accepted(&self, difficulty: f64) {
        self.accepted_batch(1, difficulty);
    }

    pub(crate) fn unresolved_counter(&self, pool: usize) -> Arc<AtomicU64> {
        self.registry.pool_counters[pool].unresolved_submits.clone()
    }

    pub fn accepted_batch(&self, count: u32, difficulty: f64) {
        let mut s = self.slot.observed.lock().unwrap();
        s.accepted = s.accepted.saturating_add(count.into());
        if let Some(pool) = s.pool {
            self.registry.pool_counters[pool]
                .accepted
                .fetch_add(count.into(), Ordering::Relaxed);
            if count > 0
                && let Some(id) = s.awaiting_first_share.take()
            {
                tracing::info!(handoff_id=%id,stage="first_accepted",session=self.id,pool=%self.config.pools[pool].name,epoch=s.epoch,"handoff");
            }
        }
        s.rate
            .observe(Instant::now(), difficulty, self.config.ewma_secs);
    }

    pub fn rejected(&self) {
        let mut s = self.slot.observed.lock().unwrap();
        s.rejected = s.rejected.saturating_add(1);
        if let Some(pool) = s.pool {
            self.registry.pool_counters[pool]
                .rejected
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn try_pool(&self, pool: usize) -> bool {
        let mut admissions = self.admissions.lock().unwrap();
        let token = self.registry.circuits[pool]
            .lock()
            .unwrap()
            .admit(Instant::now());
        if let Some(token) = token {
            admissions[pool] = Some(token);
            return true;
        }
        false
    }

    pub fn pool_ok(&self, pool: usize) {
        if let Some(token) = self.admissions.lock().unwrap()[pool] {
            self.registry.circuits[pool].lock().unwrap().success(token);
        }
    }

    pub fn pool_failed(&self, pool: usize) {
        if let Some(token) = self.admissions.lock().unwrap()[pool].take() {
            self.registry.circuits[pool].lock().unwrap().failure(
                token,
                Instant::now(),
                &self.config,
            );
        }
    }

    pub fn pool_cancelled(&self, pool: usize) {
        if let Some(token) = self.admissions.lock().unwrap()[pool].take() {
            self.registry.circuits[pool].lock().unwrap().cancel(token);
        }
    }
}

impl Drop for SessionHandle {
    fn drop(&mut self) {
        self.registry.sessions.lock().unwrap().remove(&self.id);
        self.finish_handoff(&mut self.slot.observed.lock().unwrap());
        for (pool, token) in self.admissions.get_mut().unwrap().iter().enumerate() {
            if let Some(token) = token {
                self.registry.circuits[pool].lock().unwrap().cancel(*token);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn duration_buckets_include_equal_values_and_overflow() {
        let mut latency = Latency::default();
        for elapsed in [
            Duration::from_secs(0),
            Duration::from_micros(100),
            Duration::from_nanos(100_001),
            Duration::from_secs(121),
        ] {
            latency.observe(elapsed);
        }
        let view = latency.snapshot();
        assert_eq!(view.count, 4);
        assert_eq!(view.buckets[0].cumulative_count, 2);
        assert_eq!(view.buckets[1].cumulative_count, 3);
        assert_eq!(view.buckets.last().unwrap().cumulative_count, 3);
        assert!((view.sum_seconds - 121.000200001).abs() < 1e-10);
    }

    #[test]
    fn pool_share_counters_survive_moves_and_disconnects() {
        let cfg: Config = toml::from_str(include_str!("../relay.example.toml")).unwrap();
        let registry = Registry::new(cfg);
        {
            let session = registry.register("asic", 0).unwrap();
            session.route(0);
            session.accepted_batch(3, 4.0);
            session.route(1);
            session.rejected();
        }
        let view = registry.snapshot();
        assert!(view.sessions.is_empty());
        assert_eq!(
            (view.pools[0].accepted_shares, view.pools[0].rejected_shares),
            (3, 0)
        );
        assert_eq!(
            (view.pools[1].accepted_shares, view.pools[1].rejected_shares),
            (0, 1)
        );
    }

    #[test]
    fn rate_conserves_difficulty_weighted_work_and_decays_when_idle() {
        let start = Instant::now();
        let mut rate = Rate::new(start);
        rate.observe(start, 100.0, 100);
        assert_eq!(rate.read(start, 100), 0.0);
        let t = start + Duration::from_secs(50);
        let at_peak = 8_589_934_592.0 / std::f64::consts::E;
        assert!((rate.read(t, 100) - at_peak).abs() < 1.0);
        rate.observe(t, 25.0, 100);
        assert!((rate.read(t, 100) - at_peak).abs() < 1.0);
        // Numerically integrate the reported H/s over time for both impulses.
        let mut a = Rate::new(start);
        a.observe(start, 100.0, 100);
        let mut work = 0.0;
        for i in 1..=20000 {
            let at = start + Duration::from_millis(i * 100 - 50);
            if i == 501 {
                a.observe(t, 25.0, 100);
            }
            work += 0.1 * a.read(at, 100);
        }
        let expected = 125.0 * 4_294_967_296.0;
        assert!((work - expected).abs() < expected * 1e-6);
        assert!(a.read(start + Duration::from_secs(2000), 100) < 1.0);
    }

    #[test]
    fn only_one_probe_after_cooldown_and_old_success_is_ignored() {
        let now = Instant::now();
        let cfg = Config {
            circuit_failures: 1,
            circuit_reset_secs: 1,
            ..Config::default()
        };
        let mut c = Circuit::default();
        let old = c.admit(now).unwrap();
        c.failure(old, now, &cfg);
        c.success(old);
        assert_eq!(c.admit(now), None);
        let later = now + Duration::from_secs(2);
        let probe = c.admit(later).unwrap();
        assert_eq!(c.admit(later), None);
        c.cancel(probe);
        let next = c.admit(later).unwrap();
        c.success(probe);
        assert_eq!(c.status(later), "half-open");
        c.success(next);
        assert_eq!(c.status(later), "closed");
    }

    #[test]
    fn balance_after_cold_start_uses_share_measurements_with_known_source_rates() {
        use crate::balancer::planned_commands as plan;
        const ASIC_HPS: f64 = 200e12;
        const COUNT: usize = 27_500;
        const PERIOD: usize = 20;
        let start = Instant::now();
        let mut rates: Vec<_> = (0..PERIOD).map(|_| Rate::new(start)).collect();
        let mut cool_until = vec![0; COUNT];
        let mut view = rpc::Telemetry {
            pools: vec![
                rpc::Pool {
                    name: "A".into(),
                    circuit: "closed".into(),
                    ..Default::default()
                },
                rpc::Pool {
                    name: "B".into(),
                    circuit: "closed".into(),
                    target_hps: Some(1e18),
                    ..Default::default()
                },
            ],
            sessions: (0..COUNT)
                .map(|i| rpc::Session {
                    id: i as u64,
                    pool: "A".into(),
                    epoch: 1,
                    ..Default::default()
                })
                .collect(),
            tolerance_hps: 10e15,
            min_samples: 8,
        };
        let mut last_outside = 0;
        let mut assigned = 0;
        for t in 1..=900 {
            let at = start + Duration::from_secs(t as u64);
            // Equal sustained work with 20 staggered phases and one accepted
            // share per ASIC every 20 seconds, starting from an empty estimator.
            rates[t % PERIOD].observe(at, ASIC_HPS * PERIOD as f64 / WORK_AT_DIFFICULTY_ONE, 120);
            if t % 5 != 0 {
                continue;
            }
            let hps: Vec<_> = rates.iter().map(|r| r.read(at, 120)).collect();
            for (i, session) in view.sessions.iter_mut().enumerate() {
                let first = (i + PERIOD - 1) % PERIOD + 1;
                session.accepted = ((t + PERIOD - first) / PERIOD) as u64;
                session.rate_hps = hps[i % PERIOD];
                session.movable =
                    t >= 120 && session.accepted >= view.min_samples && t >= cool_until[i];
            }
            for cmd in plan(&view, 64) {
                let i = cmd.session_id as usize;
                cool_until[i] = t + 60;
                view.sessions[i].pool = cmd.pool;
                view.sessions[i].epoch += 1;
            }
            assigned = view.sessions.iter().filter(|s| s.pool == "B").count();
            if (assigned as f64 * ASIC_HPS - 1e18).abs() > 10e15 {
                last_outside = t;
            }
        }
        println!(
            "cold-start model: last outside tolerance at {last_outside}s; at 900s {assigned} ASICs on B"
        );
        assert!(last_outside < 900);
        assert!((assigned as f64 * ASIC_HPS - 1e18).abs() <= 10e15);
    }

    #[test]
    fn offline_releases_an_unconsumed_move_and_allows_a_new_epoch() {
        let cfg: Config = toml::from_str(include_str!("../relay.example.toml")).unwrap();
        let reg = Registry::new(cfg);
        let mut s = reg.register("asic", 0).unwrap();
        let mut request = rpc::MoveCommand {
            session_id: s.id,
            expected_epoch: s.route(0),
            pool: "B".into(),
        };
        reg.queue_move(&request).unwrap();
        s.offline();
        assert!(!reg.snapshot().sessions[0].move_pending);
        assert!(s.moves.try_recv().is_err());
        assert!(matches!(reg.queue_move(&request), Err(MoveError::Stale)));
        request.expected_epoch = s.route(0);
        reg.queue_move(&request).unwrap();
        assert_eq!(
            s.moves.try_recv().unwrap().expected_epoch,
            request.expected_epoch
        );
    }

    #[test]
    fn exchange_admits_both_epochs_or_neither() {
        let cfg: Config = toml::from_str(include_str!("../relay.example.toml")).unwrap();
        let reg = Registry::new(cfg);
        let mut a = reg.register("asic", 0).unwrap();
        let mut b = reg.register("proxy", 1).unwrap();
        let command = |id, epoch, pool: &str| rpc::MoveCommand {
            session_id: id,
            expected_epoch: epoch,
            pool: pool.into(),
        };
        let epoch_a = a.route(0);
        let epoch_b = b.route(1);
        let mut exchange = rpc::ExchangeCommand {
            first: Some(command(a.id, epoch_a, "B")),
            second: Some(command(b.id, epoch_b + 1, "A")),
        };
        assert!(matches!(
            reg.queue_exchange(&exchange),
            Err(MoveError::Stale)
        ));
        assert!(a.moves.try_recv().is_err() && b.moves.try_recv().is_err());
        assert!(reg.snapshot().sessions.iter().all(|s| !s.move_pending));
        exchange.second.as_mut().unwrap().expected_epoch = epoch_b;
        assert_eq!(reg.queue_exchange(&exchange).unwrap(), "queued");
        assert!(matches!(
            reg.queue_exchange(&exchange),
            Err(MoveError::Busy)
        ));
        assert_eq!(a.moves.try_recv().unwrap().pool, 1);
        assert_eq!(b.moves.try_recv().unwrap().pool, 0);
    }

    #[test]
    #[ignore = "27,500 independent Poisson sources across 12 fleets; run in release"]
    fn poisson_fleets_reach_true_target_at_fifteen_minutes() {
        use crate::balancer::planned_commands;
        const COUNT: usize = 27_500;
        const ASIC_HPS: f64 = 200e12;
        fn interarrival(rng: &mut u64) -> f64 {
            *rng = rng
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let u = ((*rng >> 11) as f64 + 0.5) / 9_007_199_254_740_992.0;
            -20.0 * u.ln()
        }
        let start = Instant::now();
        for seed in 1..=12_u64 {
            let mut rng = seed;
            let mut rates: Vec<_> = (0..COUNT).map(|_| Rate::new(start)).collect();
            let mut next: Vec<_> = (0..COUNT).map(|_| interarrival(&mut rng)).collect();
            let mut ready_at = vec![120; COUNT];
            let mut view = rpc::Telemetry {
                pools: vec![
                    rpc::Pool {
                        name: "A".into(),
                        circuit: "closed".into(),
                        ..Default::default()
                    },
                    rpc::Pool {
                        name: "B".into(),
                        circuit: "closed".into(),
                        target_hps: Some(1e18),
                        ..Default::default()
                    },
                ],
                sessions: (0..COUNT)
                    .map(|i| rpc::Session {
                        id: i as u64,
                        pool: "A".into(),
                        session_ceiling_hps: Some(ASIC_HPS as u64),
                        epoch: 1,
                        ..Default::default()
                    })
                    .collect(),
                tolerance_hps: 10e15,
                min_samples: 8,
            };
            for t in (5..=900).step_by(5) {
                for (i, s) in view.sessions.iter_mut().enumerate() {
                    while next[i] <= t as f64 {
                        rates[i].observe(
                            start + Duration::from_secs_f64(next[i]),
                            ASIC_HPS * 20.0 / WORK_AT_DIFFICULTY_ONE,
                            120,
                        );
                        s.accepted += 1;
                        next[i] += interarrival(&mut rng);
                    }
                    s.rate_hps = rates[i].read(start + Duration::from_secs(t), 120);
                    s.movable = s.accepted >= view.min_samples && t >= ready_at[i];
                }
                let mut active = view.sessions.iter().filter(|s| s.pool == "B").count();
                let capacity = 5000;
                view.pools[1].admission = Some(rpc::AdmissionStatus {
                    free_connections: (COUNT - active) as u64,
                    free_target_hps: Some(
                        ((capacity - active) as u128 * ASIC_HPS as u128).to_string(),
                    ),
                    ..Default::default()
                });
                for cmd in planned_commands(&view, 64) {
                    if cmd.pool == "B" {
                        active += 1
                    } else {
                        active -= 1
                    }
                    assert!(active <= capacity, "transient overfill at t={t}");
                    let i = cmd.session_id as usize;
                    view.sessions[i].pool = cmd.pool;
                    view.sessions[i].epoch += 1;
                    ready_at[i] = t + 60;
                }
            }
            let actual = view.sessions.iter().filter(|s| s.pool == "B").count() as f64 * ASIC_HPS;
            println!("Poisson seed {seed}: {:.1} PH/s assigned", actual / 1e15);
            assert!((990e15..=1e18).contains(&actual), "seed {seed}: {actual}");
        }
    }
}
