use super::{Client, request};
use crate::{
    admission::{self, ledger::Ledger},
    config::Config,
    rpc,
};
use anyhow::{Context, Result};
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tonic::Status;

#[derive(Clone)]
pub(super) struct Authority {
    cfg: Arc<Config>,
    ledger: Arc<Mutex<Ledger>>,
}
impl Authority {
    pub fn new(cfg: Config) -> Self {
        Self {
            ledger: Arc::new(Mutex::new(Ledger::new(&cfg, Instant::now(), true))),
            cfg: Arc::new(cfg),
        }
    }
    fn index(&self, pool: Option<&rpc::PoolKey>) -> Result<usize, Status> {
        let pool = pool.ok_or_else(|| Status::invalid_argument("missing pool identity"))?;
        self.cfg
            .pool_index(&pool.name)
            .filter(|&i| admission::pool_key(&self.cfg, i) == *pool)
            .ok_or_else(|| {
                Status::failed_precondition("pool endpoint or authority differs from coordinator")
            })
    }
    fn owner(id: &[u8]) -> Result<[u8; 16], Status> {
        id.try_into()
            .map_err(|_| Status::invalid_argument("invalid route owner"))
    }
    pub fn reserve(&self, req: rpc::ReserveRoute) -> Result<rpc::Empty, Status> {
        let i = self.index(req.pool.as_ref())?;
        let owner = Self::owner(&req.owner)?;
        if self.cfg.pools[i].target_hps.is_some()
            && self
                .cfg
                .inlets
                .iter()
                .find(|v| v.name == req.inlet)
                .and_then(|v| v.session_ceiling_hps)
                != req.session_ceiling_hps
        {
            return Err(Status::failed_precondition(
                "inlet capacity differs from coordinator",
            ));
        }
        if req.retired.len() > 1024 {
            return Err(Status::invalid_argument("too many retired routes"));
        }
        let mut ledger = self.ledger.lock().unwrap();
        ledger.release(owner, &req.retired);
        let result = ledger.reserve(&self.cfg, i, &req.inlet, (owner, req.route), Instant::now());
        tracing::debug!(owner=%hex::encode(owner),route=req.route,pool=%self.cfg.pools[i].name,
            inlet=%req.inlet,outcome=?result.as_ref().err().map(Status::code),"pool reservation decision");
        result?;
        Ok(rpc::Empty {})
    }
    pub fn renew(&self, req: rpc::RenewRoutes) -> Result<rpc::RenewedRoutes, Status> {
        if req.routes.len() > 1024 || req.retired.len() > 1024 {
            return Err(Status::invalid_argument("too many leases"));
        }
        let owner = Self::owner(&req.owner)?;
        let mut ledger = self.ledger.lock().unwrap();
        ledger.release(owner, &req.retired);
        Ok(rpc::RenewedRoutes {
            routes: ledger.renew(owner, &req.routes, Instant::now()),
        })
    }
    pub fn dial(&self, pool: rpc::PoolKey) -> Result<rpc::DialTicket, Status> {
        self.ledger
            .lock()
            .unwrap()
            .dial(&self.cfg, self.index(Some(&pool))?, Instant::now())
    }
    pub fn finish_dial(&self, ticket: rpc::DialTicket) -> Result<rpc::Empty, Status> {
        self.ledger.lock().unwrap().finish_dial(&ticket.id)?;
        Ok(rpc::Empty {})
    }
    pub fn traffic(&self, req: rpc::TrafficRequest) -> Result<rpc::TrafficCredit, Status> {
        let i = self.index(req.pool.as_ref())?;
        if req.frames != 1 || req.bytes == 0 {
            return Err(Status::invalid_argument("invalid frame cost"));
        }
        self.ledger
            .lock()
            .unwrap()
            .traffic(&self.cfg, i, req.bytes, Instant::now())
    }
    pub fn planner_limits(&self, view: &mut rpc::Telemetry, now: Instant) {
        let mut ledger = self.ledger.lock().unwrap();
        for p in &mut view.pools {
            if let Some(i) = self.cfg.pool_index(&p.name) {
                p.admission = Some(ledger.status(i, now));
            }
        }
        let bounds: std::collections::HashMap<_, _> = self
            .cfg
            .inlets
            .iter()
            .map(|i| (i.name.as_str(), i.session_ceiling_hps))
            .collect();
        for s in &mut view.sessions {
            s.session_ceiling_hps = bounds.get(s.source.as_str()).copied().flatten();
        }
    }
    pub fn snapshot(&self, view: &mut rpc::FleetStatus) {
        let now = Instant::now();
        let mut ledger = self.ledger.lock().unwrap();
        view.admission_warmup_ms =
            ledger.warmup_remaining(now).as_nanos().div_ceil(1_000_000) as u64;
        for (i, p) in view.pools.iter_mut().enumerate() {
            p.admission = Some(ledger.status(i, now));
        }
    }
}
const RPC_BUDGET: Duration = admission::CREDIT_AGE;
impl Client {
    pub(crate) async fn reserve(mut self, msg: rpc::ReserveRoute) -> Result<()> {
        tokio::time::timeout(
            RPC_BUDGET,
            self.rpc.reserve(request(msg, &self.auth, RPC_BUDGET)),
        )
        .await??;
        Ok(())
    }
    pub(crate) async fn renew(mut self, msg: rpc::RenewRoutes) -> Result<rpc::RenewedRoutes> {
        Ok(tokio::time::timeout(
            RPC_BUDGET,
            self.rpc.renew(request(msg, &self.auth, RPC_BUDGET)),
        )
        .await??
        .into_inner())
    }
    pub(crate) async fn traffic(mut self, msg: rpc::TrafficRequest) -> Result<rpc::TrafficCredit> {
        Ok(tokio::time::timeout(
            RPC_BUDGET,
            self.rpc.traffic(request(msg, &self.auth, RPC_BUDGET)),
        )
        .await??
        .into_inner())
    }
}

pub(crate) struct PendingDial {
    client: Client,
    ticket: rpc::DialTicket,
    until: tokio::time::Instant,
    pub(crate) latest_start: tokio::time::Instant,
}
impl PendingDial {
    pub(crate) fn until(&self) -> tokio::time::Instant {
        self.until
    }
}
impl Drop for PendingDial {
    fn drop(&mut self) {
        let mut client = self.client.clone();
        let ticket = self.ticket.clone();
        tokio::spawn(async move {
            let _ = tokio::time::timeout(
                RPC_BUDGET,
                client
                    .rpc
                    .finish_dial(request(ticket, &client.auth, RPC_BUDGET)),
            )
            .await;
        });
    }
}
pub(crate) async fn admit_dial(cfg: &Config, pool: usize) -> Result<PendingDial> {
    let mut client = cfg.admission_state.client(cfg)?;
    let start = tokio::time::Instant::now();
    let ticket = tokio::time::timeout(
        RPC_BUDGET,
        client.rpc.dial(request(
            admission::pool_key(cfg, pool),
            &client.auth,
            RPC_BUDGET,
        )),
    )
    .await
    .context("expired pool dial grant")??
    .into_inner();
    let until = start + Duration::from_millis(ticket.ttl_ms.min(6000));
    anyhow::ensure!(
        start.elapsed() < RPC_BUDGET && tokio::time::Instant::now() < until,
        "stale pool dial grant"
    );
    Ok(PendingDial {
        client,
        ticket,
        until,
        latest_start: start + RPC_BUDGET,
    })
}
