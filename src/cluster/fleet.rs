//! One serialized decision uses the reporter's full snapshot. Other nodes
//! retain only their measured and projected pool totals between reports.
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    time::{Duration, Instant},
};

use tonic::Status;

use crate::{balancer, config::Config, rpc};

const MAX_NODES: usize = 128;
const MAX_SESSIONS: usize = 65_536;
type Instance = [u8; 16];

struct Node {
    received: Instant,
    sequence: u64,
    sessions: u32,
    pending: usize,
    actual: Vec<i128>,
    projected: Vec<i128>,
    held: Vec<i128>,
    accepted_shares: u64,
    rejected_shares: u64,
}
struct Owner {
    pool: usize,
    rate: i128,
}

pub(super) struct Fleet {
    config: Config,
    indexes: HashMap<String, usize>,
    started: Instant,
    period: Duration,
    lease: Duration,
    nodes: BTreeMap<Instance, Node>,
    // Each entry is one command, including both legs of an exchange.
    grants: VecDeque<Instant>,
    reports: u64,
    issued_moves: u64,
    expired_nodes: u64,
    last_plan_us: u64,
}

impl Fleet {
    pub(super) fn new(config: Config, now: Instant) -> Self {
        let period = Duration::from_secs(config.balance_interval_secs);
        let indexes = config
            .pools
            .iter()
            .enumerate()
            .map(|(i, p)| (p.name.clone(), i))
            .collect();
        Self {
            config,
            indexes,
            started: now,
            period,
            lease: period * 3,
            nodes: BTreeMap::new(),
            grants: VecDeque::new(),
            reports: 0,
            issued_moves: 0,
            expired_nodes: 0,
            last_plan_us: 0,
        }
    }

    fn expire(&mut self, now: Instant) {
        let previous = self.nodes.len();
        self.nodes.retain(|id, n| {
            let live = now.duration_since(n.received) < self.lease;
            if !live {
                tracing::warn!(instance=%hex::encode(id), sequence=n.sequence, "relay membership expired");
            }
            live
        });
        self.expired_nodes += (previous - self.nodes.len()) as u64;
        while self
            .grants
            .front()
            .is_some_and(|&t| now.duration_since(t) >= self.period)
        {
            self.grants.pop_front();
        }
    }

    fn read_snapshot(
        &self,
        view: &mut rpc::Telemetry,
        sequence: u64,
        now: Instant,
    ) -> Result<(Node, HashMap<u64, Owner>), Status> {
        if view.pools.len() != self.indexes.len() || view.sessions.len() > MAX_SESSIONS {
            return Err(Status::invalid_argument(
                "unexpected pool catalog or session count",
            ));
        }
        let mut seen = vec![false; self.indexes.len()];
        for pool in &mut view.pools {
            let &index = self.indexes.get(&pool.name).ok_or_else(|| {
                Status::failed_precondition("pool catalog differs from coordinator")
            })?;
            let config = &self.config.pools[index];
            let protocol = if config.sv2_authority.is_some() {
                "v2"
            } else {
                "v1"
            };
            if std::mem::replace(&mut seen[index], true) || pool.protocol != protocol {
                return Err(Status::failed_precondition(
                    "duplicate pool or incompatible protocol",
                ));
            }
            pool.target_hps = config.target_hps.as_ref().map(|t| t.whole() as f64);
        }
        view.tolerance_hps = self.config.tolerance_hps;
        let mut node = Node {
            received: now,
            sequence,
            sessions: view.sessions.len() as u32,
            pending: 0,
            actual: vec![0; seen.len()],
            projected: vec![0; seen.len()],
            held: vec![0; seen.len()],
            accepted_shares: view
                .pools
                .iter()
                .fold(0u64, |sum, p| sum.saturating_add(p.accepted_shares)),
            rejected_shares: view
                .pools
                .iter()
                .fold(0u64, |sum, p| sum.saturating_add(p.rejected_shares)),
        };
        let mut owners = HashMap::with_capacity(view.sessions.len());
        for s in &view.sessions {
            if s.pool.is_empty() {
                continue;
            }
            let rate = balancer::hps(s.rate_hps)
                .ok_or_else(|| Status::out_of_range("invalid session rate"))?;
            let &pool = self
                .indexes
                .get(&s.pool)
                .ok_or_else(|| Status::invalid_argument("unknown routed pool"))?;
            let projected = if s.move_pending {
                node.pending += 1;
                *self
                    .indexes
                    .get(&s.pending_pool)
                    .ok_or_else(|| Status::invalid_argument("unknown pending pool"))?
            } else {
                pool
            };
            node.actual[pool] += rate;
            node.held[pool] += rate;
            if projected != pool {
                node.held[projected] += rate;
            }
            node.projected[projected] += rate;
            if owners.insert(s.id, Owner { pool, rate }).is_some() {
                return Err(Status::invalid_argument("duplicate session ID"));
            }
        }
        Ok((node, owners))
    }

    pub(super) fn report(
        &mut self,
        msg: rpc::NodeReport,
        now: Instant,
    ) -> Result<rpc::Decisions, Status> {
        self.expire(now);
        let id: Instance = msg
            .instance
            .as_slice()
            .try_into()
            .map_err(|_| Status::invalid_argument("instance must be 16 bytes"))?;
        if msg.sequence == 0
            || self
                .nodes
                .get(&id)
                .is_some_and(|n| msg.sequence <= n.sequence)
        {
            return Err(Status::failed_precondition("obsolete node report"));
        }
        if self.nodes.len() >= MAX_NODES && !self.nodes.contains_key(&id) {
            return Err(Status::resource_exhausted("fleet node limit"));
        }
        let mut view = msg
            .snapshot
            .ok_or_else(|| Status::invalid_argument("missing snapshot"))?;
        let (mut current, owners) = self.read_snapshot(&mut view, msg.sequence, now)?;
        let mut other = vec![(0, 0); self.indexes.len()];
        let mut other_pending = 0;
        for (_, n) in self.nodes.iter().filter(|(k, _)| **k != id) {
            other_pending += n.pending;
            for (i, sum) in other.iter_mut().enumerate() {
                sum.0 += n.projected[i];
                sum.1 += n.held[i];
            }
        }
        let cap = self.config.max_moves_per_tick;
        let mut commands = Vec::new();
        if now.duration_since(self.started) >= self.lease {
            let other = self
                .config
                .pools
                .iter()
                .zip(other)
                .map(|(p, v)| (p.name.clone(), v))
                .collect();
            for action in balancer::plan_with_peers(
                &view,
                &other,
                cap.saturating_sub(other_pending),
                cap.saturating_sub(self.grants.len()),
            ) {
                for cmd in std::iter::once(&action.first).chain(action.second.as_ref()) {
                    let owner = &owners[&cmd.session_id];
                    current.projected[owner.pool] -= owner.rate;
                    current.projected[self.indexes[&cmd.pool]] += owner.rate;
                    current.held[self.indexes[&cmd.pool]] += owner.rate;
                    current.pending += 1;
                    self.grants.push_back(now);
                    self.issued_moves += 1;
                    tracing::info!(handoff_id=%crate::state::HandoffId::fleet(id,msg.sequence,cmd.session_id),
                        stage="decision",session=cmd.session_id,expected_epoch=cmd.expected_epoch,pool=%cmd.pool,"handoff");
                }
                commands.push(rpc::ExchangeCommand {
                    first: Some(action.first),
                    second: action.second,
                });
            }
        }
        if self.nodes.insert(id, current).is_none() {
            tracing::info!(instance=%hex::encode(id), sequence=msg.sequence, "relay joined fleet");
        }
        self.reports += 1;
        Ok(rpc::Decisions {
            instance: msg.instance,
            sequence: msg.sequence,
            actions: commands,
        })
    }

    pub(super) fn record_duration(&mut self, elapsed: Duration) {
        self.last_plan_us = elapsed.as_micros() as u64;
    }

    pub(super) fn status(&mut self, now: Instant) -> rpc::FleetStatus {
        self.expire(now);
        let nodes = self
            .nodes
            .iter()
            .map(|(id, n)| rpc::NodeStatus {
                instance: hex::encode(id),
                sequence: n.sequence,
                sessions: n.sessions,
                pending_moves: n.pending as u32,
                accepted_shares: n.accepted_shares,
                rejected_shares: n.rejected_shares,
                age_ms: now.duration_since(n.received).as_millis() as u64,
            })
            .collect();
        let pools = self
            .config
            .pools
            .iter()
            .enumerate()
            .map(|(i, p)| rpc::FleetPool {
                name: p.name.clone(),
                target_hps: p.target_hps.as_ref().map(|t| t.whole() as f64),
                admission: None,
                actual_hps: self.nodes.values().map(|n| n.actual[i]).sum::<i128>() as f64,
                projected_hps: self.nodes.values().map(|n| n.projected[i]).sum::<i128>() as f64,
            })
            .collect();
        rpc::FleetStatus {
            nodes,
            pools,
            reports: self.reports,
            issued_moves: self.issued_moves,
            expired_nodes: self.expired_nodes,
            lease_ms: self.lease.as_millis() as u64,
            warming_up: now.duration_since(self.started) < self.lease,
            last_plan_us: self.last_plan_us,
            admission_warmup_ms: 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    fn config() -> Config {
        toml::from_str(include_str!("../../relay.example.toml")).unwrap()
    }
    fn view(cfg: &Config, n: usize) -> rpc::Telemetry {
        rpc::Telemetry {
            pools: cfg
                .pools
                .iter()
                .map(|p| rpc::Pool {
                    name: p.name.clone(),
                    protocol: "v1".into(),
                    circuit: "closed".into(),
                    // Reporters' targets may lag a coordinator policy change.
                    target_hps: None,
                    ..Default::default()
                })
                .collect(),
            sessions: (0..n)
                .map(|id| rpc::Session {
                    id: id as u64,
                    source: "asic".into(),
                    protocol: "v1".into(),
                    pool: "A".into(),
                    epoch: 1,
                    rate_hps: 200e12,
                    accepted: 100,
                    movable: true,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
    }
    fn report(owner: u8, sequence: u64, snapshot: rpc::Telemetry) -> rpc::NodeReport {
        rpc::NodeReport {
            instance: vec![owner; 16],
            sequence,
            snapshot: Some(snapshot),
        }
    }

    #[test]
    fn lost_reply_reconciles_and_one_interval_has_one_global_budget() {
        let start = Instant::now();
        let mut cfg = config();
        cfg.max_moves_per_tick = 1;
        cfg.tolerance_hps = 0.0;
        let v = view(&cfg, 2);
        let mut fleet = Fleet::new(cfg, start);
        let now = start + fleet.lease;
        assert_eq!(
            fleet
                .report(report(0, 1, v.clone()), now)
                .unwrap()
                .actions
                .len(),
            1
        );
        // No move reached the relay. The next snapshot restores the observed
        // route, but neither a second reporter nor a retry gets extra tokens.
        for (owner, seq) in [(1, 1), (0, 2)] {
            assert!(
                fleet
                    .report(report(owner, seq, v.clone()), now)
                    .unwrap()
                    .actions
                    .is_empty()
            );
        }
        let current = fleet.status(now);
        assert_eq!(current.pools[1].projected_hps, 0.);
        assert_eq!(current.issued_moves, 1);
        assert_eq!(
            fleet
                .report(report(0, 3, v.clone()), now + fleet.period)
                .unwrap()
                .actions
                .len(),
            1
        );
        assert!(fleet.report(report(0, 2, v), now + fleet.period).is_err());
    }

    #[test]
    #[ignore = "measures the in-process coordinator on 27,500 modeled ASICs"]
    fn four_relays_converge_on_one_shared_target() {
        let cfg = config();
        let mut snapshots = vec![view(&cfg, 6875); 4];
        let start = Instant::now();
        let mut fleet = Fleet::new(cfg, start);
        let encoded = report(1, 1, snapshots[0].clone()).encoded_len();
        let mut micros = Vec::new();
        let mut now = start;
        for seq in 1..=100 {
            now += fleet.period;
            let mut issued = 0;
            for (owner, snapshot) in snapshots.iter_mut().enumerate() {
                let input = report(owner as u8, seq, snapshot.clone());
                let timer = Instant::now();
                let result = fleet.report(input, now).unwrap();
                micros.push(timer.elapsed().as_micros());
                for pair in result.actions {
                    for cmd in pair.first.into_iter().chain(pair.second) {
                        let s = &mut snapshot.sessions[cmd.session_id as usize];
                        assert_eq!(s.epoch, cmd.expected_epoch);
                        s.pool = cmd.pool;
                        s.epoch += 1;
                        issued += 1;
                    }
                }
            }
            assert!(issued <= 64);
        }
        let status = fleet.status(now);
        assert_eq!(status.nodes.len(), 4);
        assert_eq!(status.pools[1].target_hps, Some(1e18));
        assert!((status.pools[1].actual_hps - 1e18).abs() <= 5e15);
        micros.sort_unstable();
        println!(
            "cluster model: 4 x 6875, {} reports, {} B/report, service p50={} us, p95={} us, p99={} us, B={} PH/s",
            micros.len(),
            encoded,
            micros[199],
            micros[379],
            micros[395],
            status.pools[1].actual_hps / 1e15
        );
    }
}
