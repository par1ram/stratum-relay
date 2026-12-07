//! Route leases and short-lived traffic credit, shared by every upstream transport.
pub(crate) mod ledger;
use crate::{cluster, config::Config, dial_guard::DialDeferred, rpc};
use anyhow::{Context, Result, ensure};
use ledger::Ledger;
use serde::Deserialize;
use std::{
    collections::HashMap,
    net::{Shutdown, TcpStream as StdSocket},
    sync::{
        Arc, Mutex, OnceLock, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;

pub(crate) const LEASE_HOLD: Duration = Duration::from_secs(8);
const LEASE_USE: Duration = Duration::from_secs(6);
pub(crate) const CREDIT_AGE: Duration = Duration::from_millis(250);
const BATCH: usize = 1024;

#[derive(Clone, Copy, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Limits {
    pub connections: u64,
    pub frames_per_second: u64,
    pub bytes_per_second: u64,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            connections: 64,
            frames_per_second: 256,
            bytes_per_second: 1024 * 1024,
        }
    }
}
impl Limits {
    pub(super) fn validate(&self) -> Result<()> {
        ensure!(
            (1..=65536).contains(&self.connections),
            "pool_limits.connections must be in 1..=65536"
        );
        ensure!(
            (1..=1_000_000_000).contains(&self.frames_per_second),
            "invalid pool frame limit"
        );
        ensure!(
            (1..=1u64 << 40).contains(&self.bytes_per_second),
            "invalid pool byte limit"
        );
        Ok(())
    }
}

#[derive(Default)]
pub struct Runtime(Arc<Shared>);
#[derive(Default)]
struct Shared {
    owner: OnceLock<[u8; 16]>,
    counter: AtomicU64,
    local: OnceLock<Mutex<Ledger>>,
    remote: OnceLock<cluster::Client>,
    // Only weak references: the lifetime of a route belongs to its wire writer.
    routes: Mutex<HashMap<u64, Weak<Lease>>>,
    retired: Mutex<Vec<u64>>,
    credits: OnceLock<Vec<tokio::sync::Mutex<Credit>>>,
}
#[derive(Default)]
struct Credit {
    expires: Option<Instant>,
    retry_after: Option<Instant>,
    frames: u64,
    bytes: u64,
}
impl Clone for Runtime {
    fn clone(&self) -> Self {
        Self::default()
    }
}
impl Runtime {
    pub(crate) fn client(&self, cfg: &Config) -> Result<cluster::Client> {
        if let Some(client) = self.0.remote.get() {
            return Ok(client.clone());
        }
        let client = cluster::Client::new(cfg.cluster.as_ref().context("missing cluster")?)?;
        Ok(self.0.remote.get_or_init(|| client).clone())
    }
    pub(crate) fn owner(&self) -> [u8; 16] {
        *self.0.owner.get_or_init(rand::random)
    }
    fn local(&self, cfg: &Config) -> &Mutex<Ledger> {
        self.0
            .local
            .get_or_init(|| Mutex::new(Ledger::new(cfg, Instant::now(), false)))
    }
    fn take_retired(&self) -> Vec<u64> {
        let mut retired = self.0.retired.lock().unwrap();
        let start = retired.len().saturating_sub(BATCH);
        retired.split_off(start)
    }
    pub(crate) fn status(&self, cfg: &Config, pool: usize) -> Option<rpc::AdmissionStatus> {
        cfg.cluster
            .is_none()
            .then(|| self.local(cfg).lock().unwrap().status(pool, Instant::now()))
    }
}

pub(crate) fn pool_key(cfg: &Config, index: usize) -> rpc::PoolKey {
    let p = &cfg.pools[index];
    rpc::PoolKey {
        name: p.name.clone(),
        address: p.address.clone(),
        authority: p.sv2_authority.map(|k| k.to_string()).unwrap_or_default(),
    }
}

pub(crate) struct Route {
    lease: Arc<Lease>,
    pool: usize,
}
struct Lease {
    pool: usize,
    cfg: Arc<Config>,
    id: u64,
    fence: Mutex<Fence>,
}
struct Fence {
    until: Option<Instant>,
    socket: Option<StdSocket>,
    fenced: bool,
}
impl Fence {
    fn check(&mut self, now: Instant) -> Result<()> {
        if self.until.is_some_and(|t| now >= t) {
            self.close();
        }
        ensure!(!self.fenced, "pool route lease expired");
        Ok(())
    }
    fn close(&mut self) {
        self.fenced = true;
        if let Some(s) = self.socket.take() {
            let _ = s.shutdown(Shutdown::Both);
        }
    }
}
impl Drop for Lease {
    fn drop(&mut self) {
        self.fence.get_mut().unwrap().close();
        let rt = &self.cfg.admission_state;
        tracing::debug!(owner=%hex::encode(rt.owner()),route=self.id,pool=%self.cfg.pools[self.pool].name,"closed pool route");
        rt.0.routes.lock().unwrap().remove(&self.id);
        if self.cfg.cluster.is_some() {
            let mut ids = rt.0.retired.lock().unwrap();
            // The coordinator independently expires unreported releases.
            if ids.len() < 65536 {
                ids.push(self.id);
            }
        } else {
            rt.local(&self.cfg)
                .lock()
                .unwrap()
                .release(rt.owner(), &[self.id]);
        }
    }
}
impl Route {
    pub(crate) async fn reserve(cfg: Arc<Config>, pool: usize, inlet: &str) -> Result<Self> {
        let rt = &cfg.admission_state;
        let id = rt.0.counter.fetch_add(1, Ordering::Relaxed);
        let owner = rt.owner();
        let start = Instant::now();
        if cfg.cluster.is_some() {
            let _slot = cfg
                .dial_state
                .pool(pool, cfg.pools.len(), cfg.upstream_dials)
                .enter_reservation()?;
            rt.client(&cfg)?
                .reserve(rpc::ReserveRoute {
                    pool: Some(pool_key(&cfg, pool)),
                    inlet: inlet.into(),
                    session_ceiling_hps: cfg
                        .inlets
                        .iter()
                        .find(|i| i.name == inlet)
                        .and_then(|i| i.session_ceiling_hps),
                    owner: owner.to_vec(),
                    route: id,
                    retired: rt.take_retired(),
                })
                .await
                .context(DialDeferred("fleet route unavailable"))?;
        } else {
            rt.local(&cfg)
                .lock()
                .unwrap()
                .reserve(&cfg, pool, inlet, (owner, id), start)
                .context(DialDeferred("pool route unavailable"))?;
        }
        tracing::debug!(owner=%hex::encode(owner),route=id,pool=%cfg.pools[pool].name,inlet,"acquired pool route");
        let lease = Arc::new(Lease {
            pool,
            cfg: cfg.clone(),
            id,
            fence: Mutex::new(Fence {
                until: cfg.cluster.is_some().then_some(start + LEASE_USE),
                socket: None,
                fenced: false,
            }),
        });
        rt.0.routes
            .lock()
            .unwrap()
            .insert(id, Arc::downgrade(&lease));
        Ok(Self { lease, pool })
    }

    pub(crate) fn attach(&self, socket: TcpStream) -> Result<TcpStream> {
        let mut fence = self.lease.fence.lock().unwrap();
        fence.check(Instant::now())?;
        let socket = socket.into_std()?;
        fence.socket = Some(socket.try_clone()?);
        Ok(TcpStream::from_std(socket)?)
    }

    pub(crate) async fn charge(&self, bytes: usize) -> Result<()> {
        let cfg = &self.lease.cfg;
        let rt = &cfg.admission_state;
        let credits =
            rt.0.credits
                .get_or_init(|| cfg.pools.iter().map(|_| Default::default()).collect());
        let mut credit = credits[self.pool].lock().await;
        let now = Instant::now();
        self.lease.fence.lock().unwrap().check(now)?;
        let bytes = bytes as u64;
        if credit.expires.is_none_or(|t| now >= t) || credit.frames == 0 || credit.bytes < bytes {
            ensure!(
                !credit.retry_after.is_some_and(|t| t > now),
                DialDeferred("pool traffic budget exhausted")
            );
            let reply = if cfg.cluster.is_some() {
                rt.client(cfg)?
                    .traffic(rpc::TrafficRequest {
                        pool: Some(pool_key(cfg, self.pool)),
                        frames: 1,
                        bytes,
                    })
                    .await
            } else {
                rt.local(cfg)
                    .lock()
                    .unwrap()
                    .traffic(cfg, self.pool, bytes, now)
                    .map_err(Into::into)
            };
            let grant = reply
                .inspect_err(|_| {
                    credit.retry_after = Some(Instant::now() + Duration::from_millis(100));
                })
                .context(DialDeferred("pool traffic budget unavailable"))?;
            ensure!(
                Instant::now() < now + CREDIT_AGE && grant.frames >= 1 && grant.bytes >= bytes,
                "stale or insufficient pool credit"
            );
            *credit = Credit {
                expires: Some(now + CREDIT_AGE),
                frames: grant.frames,
                bytes: grant.bytes,
                retry_after: None,
            };
        }
        self.lease.fence.lock().unwrap().check(Instant::now())?;
        credit.frames -= 1;
        credit.bytes -= bytes;
        Ok(())
    }
}

pub(crate) async fn watch(cfg: Arc<Config>, stop: CancellationToken) -> Result<()> {
    // Renewal batches may wait on the network. A separate timer closes idle
    // sockets on schedule even if renewal of unrelated batches is slow.
    let sweep = async {
        let mut tick = tokio::time::interval(Duration::from_millis(500));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
            let routes: Vec<_> = cfg
                .admission_state
                .0
                .routes
                .lock()
                .unwrap()
                .values()
                .cloned()
                .collect();
            for entry in routes {
                if let Some(lease) = entry.upgrade() {
                    let _ = lease.fence.lock().unwrap().check(Instant::now());
                }
            }
        }
    };
    tokio::select! {
        result=renew_loop(&cfg,stop.clone())=>result,
        ()=sweep=>Ok(()),
        _=stop.cancelled()=>Ok(()),
    }
}
async fn renew_loop(cfg: &Config, stop: CancellationToken) -> Result<()> {
    let rt = &cfg.admission_state;
    let client = rt.client(cfg)?;
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! { _=stop.cancelled()=>return Ok(()), _=tick.tick()=>{} }
        let now = Instant::now();
        let routes: Vec<_> = rt.0.routes.lock().unwrap().values().cloned().collect();
        let mut renew = Vec::new();
        for weak in routes {
            if let Some(route) = weak.upgrade() {
                let mut fence = route.fence.lock().unwrap();
                if fence.check(now).is_ok()
                    && fence
                        .until
                        .is_some_and(|t| t <= now + Duration::from_secs(4))
                {
                    renew.push((route.id, weak));
                }
            }
        }
        // Each batch has its own request-start fence. Failure cannot extend a lease.
        let mut chunks = renew.chunks(BATCH);
        loop {
            let chunk = chunks.next().unwrap_or(&[]);
            let retired = rt.take_retired();
            if chunk.is_empty() && retired.is_empty() {
                break;
            }
            let start = Instant::now();
            let request = rpc::RenewRoutes {
                owner: rt.owner().to_vec(),
                routes: chunk.iter().map(|v| v.0).collect(),
                retired,
            };
            if let Ok(reply) = client.clone().renew(request).await {
                let live: std::collections::HashSet<_> = reply.routes.into_iter().collect();
                for (id, weak) in chunk {
                    if let Some(route) = weak.upgrade() {
                        let mut fence = route.fence.lock().unwrap();
                        if fence.check(Instant::now()).is_ok() {
                            if live.contains(id) {
                                fence.until = Some(start + LEASE_USE)
                            } else {
                                fence.close()
                            }
                        }
                    }
                }
            } else {
                break;
            }
        }
    }
}
