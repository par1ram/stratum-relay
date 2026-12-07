use std::{collections::HashMap, net::SocketAddr, time::Duration};

use anyhow::Result;
use tokio::time::{MissedTickBehavior, interval};
use tokio_util::sync::CancellationToken;

use crate::{control, rpc};

#[path = "balance_kernel.rs"]
mod kernel;
use kernel::{gain, project};

pub(crate) struct Action {
    pub(crate) first: rpc::MoveCommand,
    pub(crate) second: Option<rpc::MoveCommand>,
}

#[derive(Clone, Copy)]
struct Worker {
    id: u64,
    epoch: u64,
    hps: i128,
    ceiling: Option<u64>,
}

struct Pool<'a> {
    info: &'a rpc::Pool,
    excess: i128,
    // Measured room at a capped pool. Credit departures only after they commit.
    room: i128,
    free_capacity: Option<u128>,
    free_connections: u64,
    can_receive: bool,
    workers: Vec<Worker>,
}

impl Pool<'_> {
    fn fits(&self, worker: &Worker) -> bool {
        self.free_connections > 0
            && worker.hps <= self.room
            && self
                .free_capacity
                .is_none_or(|room| worker.ceiling.is_some_and(|cost| u128::from(cost) <= room))
    }
    fn hold(&mut self, worker: Worker) {
        self.room -= worker.hps;
        self.free_connections -= 1;
        if let Some(room) = &mut self.free_capacity {
            *room -= u128::from(worker.ceiling.expect("checked candidate"));
        }
    }
}

#[derive(Clone, Copy)]
struct Transfer {
    from: usize,
    to: usize,
    worker: usize,
    counterparty: Option<usize>,
}

// Match the configuration's supported scale. With at most 65536 sessions
// the sum and the signed error arithmetic stay far inside the i128 range.
pub(crate) fn hps(rate: f64) -> Option<i128> {
    (0.0..=1e30).contains(&rate).then(|| rate.round() as i128)
}

fn eligible(source: &Pool<'_>, target: &Pool<'_>, band: i128) -> bool {
    source.excess > 0
        && target.excess < 0
        && target.can_receive
        && (source.excess > band || -target.excess > band)
}

fn single(pools: &[Pool<'_>], band: i128) -> Option<Transfer> {
    let mut best = None;
    let mut best_gain = 0;
    for (from, source) in pools.iter().enumerate() {
        let Some(last) = source.workers.last() else {
            continue;
        };
        for (to, target) in pools.iter().enumerate() {
            if !eligible(source, target, band) {
                continue;
            }
            let s = source.excess;
            let d = -target.excess;
            // Under bulk demand take the next session in an order fixed
            // independently of share arrivals. Ranking thousands of equivalent
            // miners by noisy EWMA systematically selects positive fluctuations.
            let (index, improvement) = if last.hps <= s.min(d) && target.fits(last) {
                (source.workers.len() - 1, gain(s, -d, last.hps))
            } else {
                let Some(best) = source
                    .workers
                    .iter()
                    .enumerate()
                    .filter(|(_, w)| target.fits(w))
                    .map(|(i, w)| (i, gain(s, -d, w.hps)))
                    .max_by_key(|&(_, g)| g)
                else {
                    continue;
                };
                best
            };
            if improvement > best_gain {
                best_gain = improvement;
                best = Some(Transfer {
                    from,
                    to,
                    worker: index,
                    counterparty: None,
                });
            }
        }
    }
    best
}

fn exchange(pools: &[Pool<'_>], band: i128) -> Option<Transfer> {
    // At a one-move local minimum, find the best pair without enumerating
    // the Cartesian product. For fixed forward rate the absolute-error cost
    // is convex in the return rate and minimized at (or around) the midpoint.
    let mut best = None;
    let mut best_gain = 0;
    for (to, target) in pools.iter().enumerate() {
        if !target.can_receive || target.excess >= 0 || target.workers.is_empty() {
            continue;
        }
        let mut returns: Vec<_> = target.workers.iter().enumerate().collect();
        returns.sort_unstable_by_key(|(_, w)| w.hps);
        for (from, source) in pools.iter().enumerate() {
            if !source.can_receive || !eligible(source, target, band) {
                continue;
            }
            let s = source.excess;
            let d = -target.excess;
            let returns: Vec<_> = returns
                .iter()
                .copied()
                .filter(|(_, back)| source.fits(back))
                .collect();
            for (index, w) in source
                .workers
                .iter()
                .enumerate()
                .filter(|(_, w)| target.fits(w))
            {
                let split = returns.partition_point(|(_, back)| 2 * (w.hps - back.hps) > s + d);
                for k in [
                    split.checked_sub(1),
                    (split < returns.len()).then_some(split),
                ]
                .into_iter()
                .flatten()
                {
                    let (back, other) = returns[k];
                    let improvement = gain(s, -d, w.hps - other.hps);
                    if improvement > best_gain {
                        best_gain = improvement;
                        best = Some(Transfer {
                            from,
                            to,
                            worker: index,
                            counterparty: Some(back),
                        });
                    }
                }
            }
        }
    }
    best
}

fn command(worker: Worker, target: &mut Pool<'_>) -> rpc::MoveCommand {
    if target.info.circuit == "probe-ready" {
        target.can_receive = false;
    }
    rpc::MoveCommand {
        session_id: worker.id,
        expected_epoch: worker.epoch,
        pool: target.info.name.clone(),
    }
}

pub(crate) fn plan(view: &rpc::Telemetry, limit: usize) -> Vec<Action> {
    plan_with_peers(view, &HashMap::new(), limit, limit)
}

/// Other owners contribute projected load. Only this owner's sessions and
/// circuits are candidates for the commands returned on its connection.
pub(crate) fn plan_with_peers(
    view: &rpc::Telemetry,
    other: &HashMap<String, (i128, i128)>,
    pending_budget: usize,
    interval_budget: usize,
) -> Vec<Action> {
    let index: HashMap<_, _> = view
        .pools
        .iter()
        .enumerate()
        .map(|(i, p)| (p.name.as_str(), i))
        .collect();
    let mut pools: Vec<_> = view
        .pools
        .iter()
        .map(|p| Pool {
            info: p,
            excess: other.get(&p.name).map_or(0, |v| v.0),
            free_connections: p
                .admission
                .as_ref()
                .map_or(u64::MAX, |a| a.free_connections),
            free_capacity: p
                .admission
                .as_ref()
                .and_then(|a| a.free_target_hps.as_ref())
                .map(|v| v.parse().unwrap_or(0)),
            room: p.target_hps.map_or(i128::MAX, |v| {
                v as i128 - other.get(&p.name).map_or(0, |v| v.1)
            }),
            workers: Vec::new(),
            can_receive: matches!(p.circuit.as_str(), "closed" | "probe-ready"),
        })
        .collect();
    let mut available = pending_budget;
    for s in &view.sessions {
        if s.pool.is_empty() {
            continue;
        }
        if s.move_pending {
            available = available.saturating_sub(1);
        }
        let route = if s.move_pending {
            &s.pending_pool
        } else {
            &s.pool
        };
        let Some(&i) = index.get(route.as_str()) else {
            continue;
        };
        let Some(rate) = hps(s.rate_hps) else {
            return Vec::new();
        };
        pools[i].excess += rate;
        pools[i].room -= rate;
        if s.move_pending
            && route != &s.pool
            && let Some(&actual) = index.get(s.pool.as_str())
        {
            pools[actual].room -= rate;
        }
        if s.movable && !s.move_pending && rate > 0 {
            pools[i].workers.push(Worker {
                id: s.id,
                epoch: s.epoch,
                hps: rate,
                ceiling: s.session_ceiling_hps,
            });
        }
    }
    available = available.min(interval_budget);
    if available == 0 {
        return Vec::new();
    }
    let total: i128 = pools.iter().map(|p| p.excess).sum();
    let requested: i128 = pools
        .iter()
        .filter_map(|p| p.info.target_hps.and_then(hps))
        .sum();
    for p in &mut pools {
        let target = match p.info.target_hps {
            None => (total - requested).max(0),
            Some(v) if requested > total => (v * (total as f64 / requested as f64)).round() as i128,
            Some(v) => v.round() as i128,
        };
        p.excess -= target;
        p.workers.sort_unstable_by_key(|w| w.id.reverse_bits());
    }

    // Reserve half the requested tolerance for estimation error. When
    // outside this inner band, optimize distance to the target itself.
    let band = (view.tolerance_hps / 2.0).floor() as i128;
    let mut actions = Vec::new();
    while available > 0 {
        if !pools.iter().any(|p| p.excess.abs() > band) {
            break;
        }
        let step = single(&pools, band)
            .or_else(|| (available >= 2).then(|| exchange(&pools, band)).flatten());
        let Some(step) = step else { break };
        let worker = pools[step.from].workers.swap_remove(step.worker);
        let back = step
            .counterparty
            .map(|i| pools[step.to].workers.swap_remove(i));
        pools[step.to].hold(worker);
        if let Some(w) = back {
            pools[step.from].hold(w);
        }
        let net = worker.hps - back.map_or(0, |w| w.hps);
        let (left, right) = project(pools[step.from].excess, pools[step.to].excess, net);
        pools[step.from].excess = left;
        pools[step.to].excess = right;
        let first = command(worker, &mut pools[step.to]);
        let second = back.map(|w| command(w, &mut pools[step.from]));
        available -= 1 + usize::from(second.is_some());
        actions.push(Action { first, second });
    }
    actions
}

#[cfg(test)]
pub(crate) fn planned_commands(view: &rpc::Telemetry, limit: usize) -> Vec<rpc::MoveCommand> {
    plan(view, limit)
        .into_iter()
        .flat_map(|a| std::iter::once(a.first).chain(a.second))
        .collect()
}

pub async fn run(
    address: SocketAddr,
    period: Duration,
    limit: usize,
    stop: CancellationToken,
) -> Result<()> {
    // The channel reconnects after transport failures without stopping the data plane.
    let mut client = control::client(address)?;
    let mut tick = interval(period);
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = stop.cancelled() => return Ok(()),
            _ = tick.tick() => {}
        }
        let cycle = async {
            let snapshot = client.snapshot(rpc::Empty {}).await?.into_inner();
            for action in plan(&snapshot, limit) {
                let session = action.first.session_id;
                let response = match action.second {
                    Some(second) => {
                        client
                            .exchange(rpc::ExchangeCommand {
                                first: Some(action.first),
                                second: Some(second),
                            })
                            .await
                    }
                    None => client.r#move(action.first).await,
                };
                match response {
                    Ok(reply) => {
                        tracing::info!(session, outcome=%reply.into_inner().outcome, "balance decision")
                    }
                    Err(error)
                        if matches!(
                            error.code(),
                            tonic::Code::NotFound
                                | tonic::Code::FailedPrecondition
                                | tonic::Code::Aborted
                        ) =>
                    {
                        tracing::debug!(session, %error, "route changed before move");
                    }
                    Err(error) => return Err(error),
                }
            }
            Ok::<_, tonic::Status>(())
        };
        tokio::select! {
            _ = stop.cancelled() => return Ok(()),
            result = cycle => if let Err(error) = result { tracing::warn!(%error, "control cycle failed"); },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::planned_commands as plan;
    use super::*;

    fn pool(name: &str, target_hps: Option<f64>) -> rpc::Pool {
        rpc::Pool {
            name: name.into(),
            circuit: "closed".into(),
            target_hps,
            ..Default::default()
        }
    }

    fn session(id: u64, pool: &str, rate_hps: f64) -> rpc::Session {
        rpc::Session {
            id,
            pool: pool.into(),
            rate_hps,
            epoch: 1,
            movable: true,
            ..Default::default()
        }
    }

    #[test]
    fn moves_the_closest_whole_session_and_respects_circuits() {
        let mut view = rpc::Telemetry {
            pools: vec![pool("A", None), pool("B", Some(40.0))],
            sessions: vec![session(1, "A", 65.0), session(2, "A", 35.0)],
            tolerance_hps: 1.0,
            min_samples: 1,
        };
        assert_eq!(plan(&view, 64)[0].session_id, 2);
        view.pools[1].circuit = "open".into();
        assert!(plan(&view, 64).is_empty());
        view.pools[1].circuit = "closed".into();
        view.sessions[1].pool = "B".into();
        assert!(plan(&view, 64).is_empty()); // moving the remaining 65 worsens error
    }

    #[test]
    fn credits_in_flight_moves_and_limits_parallel_replay() {
        let mut view = rpc::Telemetry {
            pools: vec![pool("A", None), pool("B", Some(40.0))],
            sessions: (0..10).map(|id| session(id, "A", 10.0)).collect(),
            tolerance_hps: 0.0,
            min_samples: 1,
        };
        let first = plan(&view, 3);
        assert_eq!(first.len(), 3);
        for cmd in first {
            let moving = &mut view.sessions[cmd.session_id as usize];
            moving.move_pending = true;
            moving.pending_pool = cmd.pool;
        }
        assert!(plan(&view, 3).is_empty());
        assert_eq!(plan(&view, 64).len(), 1);
    }

    #[test]
    fn diagram_target_with_twenty_seven_thousand_five_hundred_asics() {
        // Idealized stable 200 TH/s estimates, no failed moves. A tick applies
        // only its bounded batch. Time includes the 120 second observation window.
        let mut view = rpc::Telemetry {
            pools: vec![pool("A", None), pool("B", Some(1e18))],
            sessions: (0..27_500).map(|id| session(id, "A", 200e12)).collect(),
            tolerance_hps: 10e15,
            min_samples: 1,
        };
        let mut elapsed = 120;
        loop {
            let commands = plan(&view, 64);
            if commands.is_empty() {
                break;
            }
            for cmd in commands {
                view.sessions[cmd.session_id as usize].pool = cmd.pool;
            }
            elapsed += 5;
            assert!(elapsed <= 900);
        }
        let delivered: f64 = view
            .sessions
            .iter()
            .filter(|s| s.pool == "B")
            .map(|s| s.rate_hps)
            .sum();
        assert!((delivered - 1e18).abs() <= 10e15);
    }

    #[test]
    fn separate_exchange_legs_cannot_spend_an_uncommitted_departure() {
        let view = rpc::Telemetry {
            pools: vec![pool("A", None), pool("B", Some(1000e15))],
            sessions: vec![
                session(1, "A", 80e15),
                session(2, "B", 920e15),
                session(3, "B", 60e15),
            ],
            tolerance_hps: 10e15,
            min_samples: 1,
        };
        assert!(super::plan(&view, 1).is_empty());
        // A successful incoming leg alone would put B at 1060 PH/s.
        assert!(super::plan(&view, 2).is_empty());
    }

    #[test]
    fn bulk_selection_is_independent_of_recent_share_ranking() {
        let mut view = rpc::Telemetry {
            pools: vec![pool("A", None), pool("B", Some(500.0))],
            sessions: (0..100).map(|id| session(id, "A", 10.0)).collect(),
            tolerance_hps: 1.0,
            min_samples: 1,
        };
        let before = plan(&view, 8);
        for s in &mut view.sessions {
            s.rate_hps = 5.0 + (s.id % 17) as f64;
        }
        assert_eq!(before, plan(&view, 8));
        view.pools[1].circuit = "probe-ready".into();
        assert_eq!(plan(&view, 8).len(), 1);
    }
}
