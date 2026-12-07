//! One authority accounts for every route, including handoffs before they commit.
use std::{
    collections::{BTreeSet, HashMap, VecDeque},
    time::{Duration, Instant},
};

use super::{CREDIT_AGE, LEASE_HOLD};
use crate::{config::Config, dial_guard::FleetDialBudget, rpc};
use tonic::Status;

type Key = ([u8; 16], u64);

struct Route {
    pool: usize,
    cost: u64,
    expires: Instant,
}
struct Bin {
    start: Instant,
    frames: u64,
    bytes: u64,
}
struct Pool {
    live: u64,
    reserved: u128,
    target: Option<u128>,
    denied_routes: u64,
    denied_dials: u64,
    granted_dials: u64,
    connecting: usize,
    denied_traffic: u64,
    dials: FleetDialBudget,
    traffic: VecDeque<Bin>,
    frames: u64,
    bytes: u64,
}

pub(crate) struct Ledger {
    pools: Vec<Pool>,
    max_connections: u64,
    dials: HashMap<[u8; 16], (usize, Instant)>,
    dial_expirations: BTreeSet<(Instant, [u8; 16])>,
    routes: HashMap<Key, Route>,
    expirations: BTreeSet<(Instant, Key)>,
    ready: Instant,
    cluster: bool,
}

impl Ledger {
    pub(crate) fn new(cfg: &Config, now: Instant, cluster: bool) -> Self {
        let pools = cfg
            .pools
            .iter()
            .map(|p| Pool {
                target: p.target_hps.as_ref().map(|t| t.whole()),
                live: 0,
                reserved: 0,
                denied_routes: 0,
                denied_dials: 0,
                granted_dials: 0,
                connecting: 0,
                denied_traffic: 0,
                frames: 0,
                bytes: 0,
                traffic: VecDeque::new(),
                dials: FleetDialBudget::empty(cfg.upstream_dials, now, CREDIT_AGE),
            })
            .collect();
        Self {
            pools,
            max_connections: cfg.pool_limits.connections,
            dials: Default::default(),
            dial_expirations: Default::default(),
            routes: HashMap::new(),
            expirations: BTreeSet::new(),
            cluster,
            ready: if cluster { now + LEASE_HOLD } else { now },
        }
    }

    fn remove(&mut self, key: Key) {
        if let Some(route) = self.routes.remove(&key) {
            self.expirations.remove(&(route.expires, key));
            let pool = &mut self.pools[route.pool];
            pool.live -= 1;
            pool.reserved -= u128::from(route.cost);
        }
    }

    fn expire(&mut self, now: Instant) {
        if !self.cluster {
            return;
        }
        while let Some(&(end, key)) = self.expirations.first() {
            if end > now {
                break;
            }
            self.remove(key);
        }
    }

    pub(crate) fn release(&mut self, owner: [u8; 16], ids: &[u64]) {
        for &id in ids {
            self.remove((owner, id));
        }
    }

    pub(crate) fn reserve(
        &mut self,
        cfg: &Config,
        pool: usize,
        inlet: &str,
        key: Key,
        now: Instant,
    ) -> Result<(), Status> {
        self.expire(now);
        self.ready(now)?;
        if self.routes.contains_key(&key) {
            return Err(Status::already_exists("route already allocated"));
        }
        let bound = cfg
            .inlets
            .iter()
            .find(|i| i.name == inlet)
            .and_then(|i| i.session_ceiling_hps);
        let target = cfg.pools[pool].target_hps.as_ref().map(|t| t.whole());
        let p = &mut self.pools[pool];
        let cost = if target.is_some() {
            bound.unwrap_or(0)
        } else {
            0
        };
        if p.live >= cfg.pool_limits.connections
            || target.is_some_and(|t| {
                cost == 0 || !crate::admission_kernel::can_reserve(p.reserved, u128::from(cost), t)
            })
        {
            p.denied_routes += 1;
            return Err(Status::resource_exhausted(
                "pool connection or hashrate capacity exhausted",
            ));
        }
        let expires = now + LEASE_HOLD;
        p.live += 1;
        p.reserved += u128::from(cost);
        self.routes.insert(
            key,
            Route {
                pool,
                cost,
                expires,
            },
        );
        self.expirations.insert((expires, key));
        Ok(())
    }

    pub(crate) fn renew(&mut self, owner: [u8; 16], ids: &[u64], now: Instant) -> Vec<u64> {
        self.expire(now);
        let mut live = Vec::new();
        for &id in ids {
            let key = (owner, id);
            if let Some(route) = self.routes.get_mut(&key) {
                self.expirations.remove(&(route.expires, key));
                route.expires = now + LEASE_HOLD;
                self.expirations.insert((route.expires, key));
                live.push(id);
            }
        }
        live
    }
    fn ready(&self, now: Instant) -> Result<(), Status> {
        if self.cluster && now < self.ready {
            return Err(Status::unavailable(
                "previous coordinator grants are draining",
            ));
        }
        Ok(())
    }

    fn remove_dial(&mut self, id: [u8; 16]) {
        if let Some((pool, expires)) = self.dials.remove(&id) {
            self.dial_expirations.remove(&(expires, id));
            self.pools[pool].connecting -= 1;
        }
    }
    pub(crate) fn finish_dial(&mut self, id: &[u8]) -> Result<(), Status> {
        self.remove_dial(
            id.try_into()
                .map_err(|_| Status::invalid_argument("invalid dial ticket"))?,
        );
        Ok(())
    }
    pub(crate) fn dial(
        &mut self,
        cfg: &Config,
        index: usize,
        now: Instant,
    ) -> Result<rpc::DialTicket, Status> {
        self.ready(now)?;
        while let Some(&(end, id)) = self.dial_expirations.first() {
            if end > now {
                break;
            }
            self.remove_dial(id);
        }
        let p = &mut self.pools[index];
        if p.connecting >= cfg.upstream_dials.max_in_flight || !p.dials.try_grant(now) {
            p.denied_dials += 1;
            return Err(Status::resource_exhausted(
                "fleet pool dial budget exhausted",
            ));
        }
        let ttl_ms = cfg.connect_timeout_ms.min(6000);
        let id = rand::random();
        let expires = now + Duration::from_millis(ttl_ms) + CREDIT_AGE;
        p.granted_dials += 1;
        p.connecting += 1;
        self.dials.insert(id, (index, expires));
        self.dial_expirations.insert((expires, id));
        Ok(rpc::DialTicket {
            id: id.to_vec(),
            ttl_ms,
        })
    }

    pub(crate) fn traffic(
        &mut self,
        cfg: &Config,
        index: usize,
        bytes: u64,
        now: Instant,
    ) -> Result<rpc::TrafficCredit, Status> {
        self.ready(now)?;
        let p = &mut self.pools[index];
        // Grants may be used for CREDIT_AGE. Keep each whole bin for an extra
        // bin width so grants at its far end cannot be recycled early.
        const BIN: Duration = Duration::from_millis(50);
        let horizon = Duration::from_secs(1) + CREDIT_AGE + BIN;
        while p
            .traffic
            .front()
            .is_some_and(|b| now.duration_since(b.start) >= horizon)
        {
            let b = p.traffic.pop_front().unwrap();
            p.frames -= b.frames;
            p.bytes -= b.bytes;
        }
        let limits = cfg.pool_limits;
        let frames_left = limits.frames_per_second - p.frames;
        let bytes_left = limits.bytes_per_second - p.bytes;
        if frames_left == 0 || bytes > bytes_left {
            p.denied_traffic += 1;
            return Err(Status::resource_exhausted("pool traffic budget exhausted"));
        }
        let credit = rpc::TrafficCredit {
            frames: frames_left.min((limits.frames_per_second / 16).clamp(1, 32)),
            bytes: bytes_left.min(bytes.max((limits.bytes_per_second / 16).clamp(1, 32768))),
        };
        if p.traffic
            .back()
            .is_none_or(|b| now.duration_since(b.start) >= BIN)
        {
            p.traffic.push_back(Bin {
                start: now,
                frames: 0,
                bytes: 0,
            });
        }
        let bin = p.traffic.back_mut().unwrap();
        bin.frames += credit.frames;
        bin.bytes += credit.bytes;
        p.frames += credit.frames;
        p.bytes += credit.bytes;
        Ok(credit)
    }

    pub(crate) fn warmup_remaining(&self, now: Instant) -> Duration {
        self.ready.saturating_duration_since(now)
    }

    pub(crate) fn status(&mut self, pool: usize, now: Instant) -> rpc::AdmissionStatus {
        self.expire(now);
        let p = &self.pools[pool];
        rpc::AdmissionStatus {
            live_slots: p.live,
            free_connections: self.max_connections - p.live,
            free_target_hps: p.target.map(|t| (t - p.reserved).to_string()),
            reserved_hps: p.reserved.to_string(),
            denied_routes: p.denied_routes,
            denied_dials: p.denied_dials,
            denied_traffic: p.denied_traffic,
            granted_dials: p.granted_dials,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn config() -> Config {
        toml::from_str(include_str!("../../relay.example.toml")).unwrap()
    }
    #[test]
    fn unknown_proxy_and_competing_transfers_cannot_spend_target_capacity() {
        let start = Instant::now();
        let mut cfg = config();
        let ceiling = 500_000_000_000_000_000;
        cfg.inlets[0].session_ceiling_hps = Some(ceiling);
        let mut book = Ledger::new(&cfg, start, true);
        let owner = [3; 16];
        assert!(book.reserve(&cfg, 1, "asic", (owner, 1), start).is_err());
        let now = start + LEASE_HOLD;
        assert!(book.reserve(&cfg, 1, "proxy", (owner, 7), now).is_err());
        book.reserve(&cfg, 0, "proxy", (owner, 7), now).unwrap();
        book.reserve(&cfg, 1, "asic", (owner, 1), now).unwrap();
        book.reserve(&cfg, 1, "asic", (owner, 2), now).unwrap();
        assert!(book.reserve(&cfg, 1, "asic", (owner, 3), now).is_err());
        assert!(book.reserve(&cfg, 1, "asic", (owner, 2), now).is_err());
        book.release([4; 16], &[1]);
        assert_eq!(book.status(1, now).reserved_hps, "1000000000000000000");
        book.release(owner, &[1, 1]);
        book.reserve(&cfg, 1, "asic", (owner, 3), now).unwrap();
        let later = now + Duration::from_secs(2);
        assert_eq!(book.renew(owner, &[2, 9], later), [2]);
        assert_eq!(book.status(1, now + LEASE_HOLD).live_slots, 1);
        assert!(book.renew(owner, &[3], now + LEASE_HOLD).is_empty());
    }
    #[test]
    fn dial_ticket_is_held_until_completion_or_deadline() {
        let cfg = Config {
            upstream_dials: crate::dial_guard::DialLimits {
                per_second: 10,
                burst: 5,
                max_in_flight: 1,
            },
            ..config()
        };
        let now = Instant::now();
        let mut book = Ledger::new(&cfg, now, true);
        let ready = now + LEASE_HOLD;
        let first = book.dial(&cfg, 1, ready).unwrap();
        assert!(book.dial(&cfg, 1, ready).is_err());
        book.finish_dial(&first.id).unwrap();
        let second = book.dial(&cfg, 1, ready).unwrap();
        book.finish_dial(&first.id).unwrap();
        assert!(book.dial(&cfg, 1, ready).is_err());
        let later = ready + Duration::from_millis(second.ttl_ms) + CREDIT_AGE;
        book.dial(&cfg, 1, later).unwrap();
    }

    #[test]
    fn replacement_does_not_replenish_during_a_predecessors_outstanding_grant() {
        let cfg = Config {
            upstream_dials: crate::dial_guard::DialLimits {
                per_second: 1,
                burst: 20,
                max_in_flight: 20,
            },
            ..config()
        };
        let boot = Instant::now();
        let mut old = Ledger::new(&cfg, boot, true);
        let restart = boot + Duration::from_secs(30);
        for _ in 0..20 {
            old.dial(&cfg, 0, restart).unwrap();
        }
        let mut next = Ledger::new(&cfg, restart, true);
        let ready = restart + LEASE_HOLD;
        assert!(next.dial(&cfg, 0, ready - Duration::from_nanos(1)).is_err());
        let mut issued = 0;
        while next.dial(&cfg, 0, ready).is_ok() {
            issued += 1;
        }
        // Old grants may all start at restart + CREDIT_AGE. Their terminal
        // burst leaves only floor(rate * remaining time) for the new authority.
        assert_eq!(issued, (LEASE_HOLD - CREDIT_AGE).as_secs());
        assert!(issued > 0);
    }
    #[test]
    fn delayed_traffic_credits_never_overlap_a_recycled_window() {
        let cfg = Config {
            pool_limits: crate::admission::Limits {
                connections: 2,
                frames_per_second: 4,
                bytes_per_second: 400,
            },
            ..config()
        };
        let now = Instant::now();
        let mut book = Ledger::new(&cfg, now, false);
        for n in 0..4 {
            book.traffic(&cfg, 0, 100, now + Duration::from_millis(n * 10))
                .unwrap();
        }
        // The last credit can still be spent at 279ms. Charging another full
        // bucket at 1000ms would violate the ceiling in a rolling second.
        assert!(
            book.traffic(&cfg, 0, 100, now + Duration::from_millis(1279))
                .is_err()
        );
        book.traffic(&cfg, 0, 100, now + Duration::from_millis(1300))
            .unwrap();
    }
}
