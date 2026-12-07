//! One task owns each miner and its dedicated pool connection. A planned move
//! prepares a second, bounded connection while the current one keeps serving.
#[path = "translation.rs"]
mod translation;
#[path = "wire.rs"]
mod wire;

use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio::{
    net::TcpStream,
    time::{Duration, Instant, sleep, sleep_until, timeout, timeout_at},
};
use tracing::{debug, warn};

use crate::{config::Config, state::SessionHandle};
use wire::{Handshake, Incompatible, Nonce, Wire, Work, error, notification, rpc_ok};

fn first_job_timeout(config: &Config) -> Duration {
    io_timeout(config).min(Duration::from_secs(config.upstream_idle_secs))
}

fn io_timeout(config: &Config) -> Duration {
    Duration::from_millis(config.io_timeout_ms)
}

enum PendingKind {
    Share {
        difficulty: f64,
        attempted: bool,
        written_at: Option<Instant>,
    },
    Handshake(Value),
    Other,
}
struct Pending {
    kind: PendingKind,
    deadline: Instant,
}

struct Prepared {
    upstream: Wire,
    work: Work,
    handshake: Handshake,
    notices: Vec<Value>,
}

fn has_rpc_id(v: &Value) -> bool {
    v.is_number() || v.is_string()
}

fn server_reply(msg: &Value) -> Option<Value> {
    if !has_rpc_id(&msg["id"]) || !msg["method"].is_string() {
        return None;
    }
    Some(if msg["method"] == "client.get_version" {
        json!({"id":msg["id"], "result":concat!("stratum-relay/", env!("CARGO_PKG_VERSION")), "error":null})
    } else {
        error(&msg["id"], 20, "unsupported server request")
    })
}

async fn answer_server_call(wire: &mut Wire, msg: &Value) -> Result<bool> {
    let Some(reply) = server_reply(msg) else {
        return Ok(false);
    };
    wire.send(&reply).await?;
    Ok(true)
}

// No candidate job has reached the miner yet. Keep only the newest job, with
// its effective settings and any subsequent updates (difficulty applies to the
// *next* job). Bound optional notifications separately from these fixed fields.
fn stage_notice(notices: &mut Vec<Value>, mut msg: Value, cap: usize) -> Result<()> {
    const SETTERS: [&str; 3] = [
        "mining.set_difficulty",
        "mining.set_extranonce",
        "mining.set_version_mask",
    ];
    let method = msg["method"]
        .as_str()
        .context("missing notification method")?;
    if method == "mining.notify" {
        let mut seen = [false; 3];
        for i in (0..notices.len()).rev() {
            let prev = notices[i]["method"].as_str().unwrap_or("");
            let redundant = match SETTERS.iter().position(|m| *m == prev) {
                Some(index) => std::mem::replace(&mut seen[index], true),
                None => prev == "mining.notify",
            };
            if redundant {
                notices.remove(i);
            }
        }
        msg["params"][8] = json!(true);
    } else if SETTERS.contains(&method) {
        let from = notices
            .iter()
            .rposition(|n| n["method"] == "mining.notify")
            .map_or(0, |i| i + 1);
        if let Some(i) = notices[from..].iter().position(|n| n["method"] == method) {
            notices.remove(from + i);
        }
    }
    ensure!(
        notices.len() < cap + 2 * SETTERS.len() + 1,
        "too many notifications during handshake"
    );
    notices.push(msg);
    Ok(())
}

// Authorizations are independent once subscribe has succeeded. Issue a window
// together and correlate ACKs by fresh integer IDs, independent of miner IDs.
async fn replay_workers(
    wire: &mut Wire,
    workers: &[Value],
    budget: Duration,
    mut has_job: bool,
    mut on_notice: impl FnMut(Value) -> Result<bool>,
) -> Result<Option<Instant>> {
    let mut first_job_by = None;
    const WINDOW: usize = 32;
    for (batch, chunk) in workers.chunks(WINDOW).enumerate() {
        let base = batch * WINDOW + 3;
        let (control, mut replies) = tokio::sync::mpsc::channel::<Value>(WINDOW);
        let writer = &mut wire.writer;
        let send = async move {
            for (i, worker) in chunk.iter().enumerate() {
                while let Ok(reply) = replies.try_recv() {
                    writer.send(&reply).await?;
                }
                let mut request = worker.clone();
                request["id"] = json!(base + i);
                writer.send(&request).await?;
            }
            while let Some(reply) = replies.recv().await {
                writer.send(&reply).await?;
            }
            anyhow::Ok(())
        };
        let reader = &mut wire.reader;
        let receive = async {
            let control = control;
            let mut pending = (base..base + chunk.len()).collect::<HashSet<_>>();
            while !pending.is_empty() {
                let msg = if let Some(at) = first_job_by {
                    timeout_at(at, reader.read())
                        .await
                        .context("first job timed out")??
                } else {
                    reader.read().await?
                };
                if let Some(reply) = server_reply(&msg) {
                    control.send(reply).await.context("worker replay stopped")?;
                } else if msg["method"].is_string() {
                    if on_notice(msg)? {
                        has_job = true;
                        first_job_by = None;
                    }
                } else {
                    let id = msg["id"]
                        .as_u64()
                        .and_then(|i| usize::try_from(i).ok())
                        .context("invalid authorization reply id")?;
                    ensure!(pending.remove(&id), "unexpected authorization reply id");
                    if !rpc_ok(&msg) {
                        return Err(Incompatible("pool declined worker replay").into());
                    }
                    ensure!(
                        msg["result"] == true,
                        "invalid authorization result during replay"
                    );
                    if !has_job {
                        first_job_by.get_or_insert_with(|| Instant::now() + budget);
                    }
                }
            }
            anyhow::Ok(())
        };
        timeout(budget, async { tokio::try_join!(send, receive) })
            .await
            .context("worker replay timed out")??;
    }
    Ok(first_job_by)
}

async fn replay(
    wire: &mut Wire,
    request: &Value,
    notices: &mut Vec<Value>,
    cap: usize,
) -> Result<Value> {
    wire.send(request).await?;
    loop {
        let msg = wire.read().await?;
        if answer_server_call(wire, &msg).await? {
            continue;
        }
        if msg["method"].is_string() {
            if msg["method"] == "mining.notify" {
                wire::job_fields(msg["params"].as_array().context("missing job parameters")?)?;
            }
            stage_notice(notices, msg, cap)?;
        } else {
            ensure!(
                msg["id"] == request["id"],
                "unexpected handshake response id"
            );
            if !rpc_ok(&msg) {
                return Err(Incompatible("pool declined session replay").into());
            }
            return Ok(msg["result"].clone());
        }
    }
}

async fn open(
    config: Arc<Config>,
    pool: usize,
    mut handshake: Handshake,
    epoch: u128,
    inlet: String,
) -> Result<Prepared> {
    let mut upstream = if config.pools[pool].sv2_authority.is_some() {
        translation::open(&config, pool, &inlet).await?
    } else {
        let permit = crate::admission::Route::reserve(config.clone(), pool, &inlet).await?;
        let stream = timeout(
            Duration::from_millis(config.connect_timeout_ms),
            config.connect_pool(pool),
        )
        .await
        .context("connection timed out")??;
        let mut wire = Wire::new(
            permit.attach(stream)?,
            config.max_line_bytes,
            io_timeout(&config),
        )?;
        wire.writer.permit = Some(permit);
        wire
    };
    let mut work = Work::default();
    let mut notices = Vec::new();
    if let Some(subscribe) = handshake.subscribe.clone() {
        // Collect asynchronous jobs in wire order while waiting for replies.
        // Nothing from the new socket reaches the miner until replay succeeds.
        let per_stage = first_job_timeout(&config);
        timeout(Duration::from_secs(config.upstream_idle_secs), async {
            let mut buffered = Vec::new();
            if let Some((request, _)) = &handshake.configure {
                let mut first = request.clone();
                first["id"] = json!(1);
                let next = timeout(
                    per_stage,
                    replay(&mut upstream, &first, &mut buffered, config.max_pending),
                )
                .await
                .context("configuration replay timed out")??;
                if let Some(msg) = handshake.confirm_replayed_config(next)? {
                    notices.push(msg);
                }
            }
            // A subscription identifier from the previous pool cannot be resumed here.
            let mut fresh_subscribe = subscribe;
            fresh_subscribe["id"] = json!(2);
            if let Some(params) = fresh_subscribe["params"].as_array_mut() {
                params.truncate(1)
            }
            let subscription = timeout(
                per_stage,
                replay(
                    &mut upstream,
                    &fresh_subscribe,
                    &mut buffered,
                    config.max_pending,
                ),
            )
            .await
            .context("subscription replay timed out")??;
            let nonce = Nonce::from_subscription(&subscription)?;
            if let Some(msg) = work.install_nonce(&mut handshake, nonce)? {
                notices.push(msg)
            }
            notices.push(notification("mining.set_difficulty", json!([1])));
            let workers = std::mem::take(&mut handshake.workers);
            let mut process = |msg: Value| -> Result<bool> {
                if let Some(msg) =
                    work.translate_notification(&mut handshake, msg, epoch, config.max_pending)?
                {
                    stage_notice(&mut notices, msg, config.max_pending)?;
                }
                Ok(work.has_job())
            };
            let mut has_job = false;
            for msg in buffered {
                has_job = process(msg)?;
            }
            let first_job_by =
                replay_workers(&mut upstream, &workers, per_stage, has_job, &mut process).await?;
            if let Some(deadline) = first_job_by {
                timeout_at(deadline, async {
                    loop {
                        let msg = upstream.read().await?;
                        if answer_server_call(&mut upstream, &msg).await? {
                            continue;
                        }
                        if process(msg)? {
                            break;
                        }
                    }
                    anyhow::Ok(())
                })
                .await
                .context("first job timed out")??;
            }
            handshake.workers = workers;
            anyhow::Ok(())
        })
        .await
        .context("session replay timed out")??;
    }
    Ok(Prepared {
        upstream,
        work,
        handshake,
        notices,
    })
}

type Opening = Pin<Box<dyn Future<Output = Result<Prepared>> + Send>>;
struct Move {
    pool: usize,
    revision: u64,
    opening: Opening,
}
struct Connection {
    upstream: Wire,
    work: Work,
    handshake: Handshake,
    pool: usize,
    epoch: u64,
    pending: HashMap<Value, Pending>,
    unresolved: Arc<AtomicU64>,
    last_received: Instant,
    first_job_by: Option<Instant>,
    // Bounds an inactive miner's ownership of a half-open probe. Normal pool
    // notifications cannot prolong this pre-authorization observation.
    awaiting_miner_until: Option<Instant>,
}

fn generation(session: u64, epoch: u64) -> u128 {
    ((session as u128) << 64) | epoch as u128
}

impl Connection {
    async fn activate(
        ctx: &SessionHandle,
        pool: usize,
        next: Prepared,
        miner: &mut Wire,
    ) -> Result<Self> {
        let epoch = ctx.route(pool);
        for msg in next.notices {
            miner.send(&msg).await?
        }
        let awaiting_miner_until = next
            .handshake
            .workers
            .is_empty()
            .then(|| Instant::now() + Duration::from_secs(ctx.config.upstream_idle_secs));
        Ok(Self {
            upstream: next.upstream,
            work: next.work,
            handshake: next.handshake,
            pool,
            epoch,
            pending: HashMap::new(),
            unresolved: ctx.unresolved_counter(pool),
            last_received: Instant::now(),
            first_job_by: None,
            awaiting_miner_until,
        })
    }

    async fn forward_request(&mut self, request: &Value, cfg: &Config) -> Result<()> {
        let Some(Pending {
            kind:
                PendingKind::Share {
                    attempted,
                    written_at,
                    ..
                },
            ..
        }) = self.pending.get_mut(&request["id"])
        else {
            return self.upstream.send(request).await;
        };
        self.upstream
            .writer
            .send_on_write(request, || *attempted = true)
            .await?;
        if cfg.pools[self.pool].sv2_authority.is_none() {
            *written_at = Some(Instant::now());
        }
        Ok(())
    }

    fn has_pending_handshake(&self) -> bool {
        self.pending
            .values()
            .any(|p| matches!(p.kind, PendingKind::Handshake(_)))
    }

    fn count_unresolved(&self) {
        let count = self
            .pending
            .values()
            .filter(|p| {
                matches!(
                    p.kind,
                    PendingKind::Share {
                        attempted: true,
                        ..
                    }
                )
            })
            .count();
        if count != 0 {
            self.unresolved.fetch_add(count as u64, Ordering::Relaxed);
        }
    }

    async fn cancel_pending(&mut self, miner: &mut Wire) -> Result<()> {
        self.count_unresolved();
        for id in std::mem::take(&mut self.pending).into_keys() {
            miner
                .send(&error(&id, 20, "upstream changed; outcome unknown"))
                .await?;
        }
        Ok(())
    }

    fn pool_message(&mut self, ctx: &SessionHandle, mut msg: Value) -> Result<Option<Value>> {
        if msg["method"].is_string() {
            let notice = self.work.translate_notification(
                &mut self.handshake,
                msg,
                generation(ctx.id, self.epoch),
                ctx.config.max_pending,
            )?;
            if self.work.has_job() && self.first_job_by.take().is_some() {
                ctx.pool_ok(self.pool);
            }
            return Ok(notice);
        }
        let id = msg["id"].clone();
        let Some(p) = self.pending.get(&id) else {
            return Ok(None); // A pool may reply to a notification with id=null.
        };
        match &p.kind {
            PendingKind::Share {
                difficulty,
                written_at,
                ..
            } => {
                if let Some(at) = written_at {
                    ctx.v1_submit_response(self.pool, at.elapsed());
                }
                ensure!(
                    !msg["error"].is_null() || msg["result"].is_boolean(),
                    "invalid upstream submit response"
                );
                if msg["error"].is_null() && msg["result"] == true {
                    ctx.accepted(*difficulty)
                } else {
                    ctx.rejected()
                }
            }
            PendingKind::Handshake(request) => {
                self.handshake
                    .record(request.clone(), &mut msg, &mut self.work)?;
                if request["method"] == "mining.authorize" && rpc_ok(&msg) {
                    let first_authorization = self.awaiting_miner_until.take().is_some();
                    if self.work.has_job() {
                        if first_authorization {
                            ctx.pool_ok(self.pool);
                        }
                    } else {
                        self.first_job_by
                            .get_or_insert_with(|| Instant::now() + first_job_timeout(&ctx.config));
                    }
                }
            }
            PendingKind::Other => {}
        }
        self.pending.remove(&id);
        Ok(Some(msg))
    }

    // Stop taking new miner requests briefly at commit. A healthy old pool can
    // finish its in-flight shares before we publish the new route.
    async fn drain_for_move(&mut self, ctx: &SessionHandle, miner: &mut Wire) -> Result<()> {
        let until = self
            .deadline(&ctx.config)
            .min(Instant::now() + io_timeout(&ctx.config));
        while !self.pending.is_empty() {
            let Ok(Ok(msg)) = timeout_at(until, self.upstream.read()).await else {
                break;
            };
            match answer_server_call(&mut self.upstream, &msg).await {
                Ok(true) => continue,
                Ok(false) if msg["method"].is_string() => continue,
                Ok(false) => match self.pool_message(ctx, msg) {
                    Ok(Some(reply)) => miner.send(&reply).await?,
                    Ok(None) => {}
                    Err(_) => break,
                },
                Err(_) => break,
            }
        }
        self.cancel_pending(miner).await
    }

    /// Returns the destination and a frame; a miner error leaves the pool healthy.
    fn miner_message(&mut self, ctx: &SessionHandle, mut msg: Value) -> Outgoing {
        let id = msg["id"].clone();
        let method = msg["method"].as_str().unwrap_or("");
        let fail = |code, reason| Outgoing::ToMiner(error(&id, code, reason));
        if id.is_null()
            && matches!(
                method,
                "mining.suggest_difficulty" | "mining.suggest_target"
            )
        {
            return Outgoing::ToPool(msg);
        }
        if !has_rpc_id(&id) || method.is_empty() {
            return fail(20, "request requires a method and id");
        }
        if self.pending.contains_key(&id) {
            return fail(20, "request id already pending");
        }
        if self.pending.len() >= ctx.config.max_pending {
            return fail(20, "too many outstanding requests");
        }
        let kind = match method {
            "mining.extranonce.subscribe" => {
                if !self.handshake.resizable {
                    self.handshake.resizable = true;
                    self.handshake.revision += 1;
                }
                return Outgoing::ToMiner(json!({"id":id, "result":true, "error":null}));
            }
            "mining.configure" | "mining.subscribe" | "mining.authorize" => {
                let outstanding = self
                    .pending
                    .values()
                    .filter(|p| {
                        matches!(&p.kind,
                    PendingKind::Handshake(req) if req["method"] == method)
                    })
                    .count();
                let cap = ctx.config.max_pending.saturating_sub(outstanding);
                if (method != "mining.authorize" && outstanding != 0)
                    || !self.handshake.can_record(&msg, cap)
                {
                    return fail(20, "invalid session request or session state limit");
                }
                PendingKind::Handshake(msg.clone())
            }
            "mining.submit" => match self.work.submit(&mut msg) {
                Ok(difficulty) => PendingKind::Share {
                    difficulty,
                    attempted: false,
                    written_at: None,
                },
                Err((code, reason)) => {
                    ctx.rejected();
                    return fail(code, reason);
                }
            },
            "mining.get_transactions" => {
                if !self.work.transactions(&mut msg) {
                    return fail(21, "stale or unknown job");
                }
                PendingKind::Other
            }
            _ => PendingKind::Other,
        };
        let timeout = if matches!(kind, PendingKind::Share { .. })
            && ctx.config.pools[self.pool].sv2_authority.is_some()
        {
            Duration::from_secs(ctx.config.sv2_share_ack_secs)
        } else {
            io_timeout(&ctx.config)
        };
        self.pending.insert(
            id,
            Pending {
                kind,
                deadline: Instant::now() + timeout,
            },
        );
        Outgoing::ToPool(msg)
    }

    fn deadline(&self, config: &Config) -> Instant {
        // A quiet SV2 pool may batch acknowledgements across multiple ASIC share
        // intervals. Individual submit deadlines still bound every pending ID.
        let mut idle = self.last_received + Duration::from_secs(config.upstream_idle_secs);
        if config.pools[self.pool].sv2_authority.is_some()
            && let Some(first_ack) = self
                .pending
                .values()
                .filter(|p| matches!(p.kind, PendingKind::Share { .. }))
                .map(|p| p.deadline)
                .min()
        {
            idle = idle.max(first_ack);
        }
        self.pending
            .values()
            .map(|p| p.deadline)
            .chain(self.first_job_by)
            .chain(
                self.awaiting_miner_until
                    .filter(|_| self.pending.is_empty()),
            )
            .min()
            .unwrap_or(idle)
            .min(idle)
    }
}
impl Drop for Connection {
    fn drop(&mut self) {
        // A downstream disconnect or cancelled session also abandons outstanding replies.
        self.count_unresolved();
    }
}
enum Outgoing {
    ToPool(Value),
    ToMiner(Value),
}

fn finish_probe(ctx: &SessionHandle, pool: usize, result: &Result<Prepared>) {
    match result {
        Err(err) if err.is::<Incompatible>() => ctx.pool_ok(pool),
        Err(err) if err.is::<crate::dial_guard::DialDeferred>() => ctx.pool_cancelled(pool),
        Err(_) => ctx.pool_failed(pool),
        Ok(next) if next.work.has_job() && !next.handshake.workers.is_empty() => ctx.pool_ok(pool),
        // An accepting TCP socket may still black-hole all Stratum messages.
        Ok(_) => {}
    }
}

async fn recover(
    ctx: &SessionHandle,
    preferred: usize,
    hs: &Handshake,
    epoch: u64,
) -> Result<(usize, Prepared)> {
    let end = Instant::now() + Duration::from_secs(ctx.config.upstream_idle_secs);
    let count = ctx.config.pools.len();
    loop {
        let mut incompatible = false;
        for offset in 0..count {
            ensure!(Instant::now() < end, "all pools unavailable");
            let pool = (preferred + offset) % count;
            if !ctx.try_pool(pool) {
                continue;
            }
            let opening = open(
                ctx.config.clone(),
                pool,
                hs.clone(),
                generation(ctx.id, epoch),
                ctx.inlet().into(),
            );
            let result = timeout_at(end, opening)
                .await
                .context("pool recovery deadline expired")
                .and_then(|r| r);
            finish_probe(ctx, pool, &result);
            match result {
                Ok(next) => return Ok((pool, next)),
                Err(e) => {
                    incompatible |= e.is::<Incompatible>();
                    debug!(pool = %ctx.config.pools[pool].name, reason = %e, "pool unavailable for session");
                }
            }
        }
        ensure!(
            !incompatible,
            "available pools require a new miner handshake"
        );
        ensure!(Instant::now() < end, "all pools unavailable");
        sleep(
            Duration::from_millis(
                ctx.config.retry_ms + rand::random_range(0..=ctx.config.retry_ms / 2),
            )
            .min(end.saturating_duration_since(Instant::now())),
        )
        .await;
    }
}

async fn recover_while_connected(
    miner: &mut Wire,
    ctx: &SessionHandle,
    preferred: usize,
    hs: &Handshake,
    epoch: u64,
) -> Result<(usize, Prepared)> {
    tokio::select! {
        result = recover(ctx, preferred, hs, epoch) => result,
        result = miner.reader.monitor_recovery(ctx.config.max_pending) => {
            result?;
            anyhow::bail!("miner input closed during pool recovery")
        }
    }
}

pub async fn run(socket: TcpStream, mut ctx: SessionHandle) -> Result<()> {
    let mut miner = Wire::new(socket, ctx.config.max_line_bytes, io_timeout(&ctx.config))?;
    let (pool, first) =
        recover_while_connected(&mut miner, &ctx, ctx.initial_pool, &Handshake::default(), 1)
            .await?;
    let mut active = Connection::activate(&ctx, pool, first, &mut miner).await?;
    let mut staged: Option<Move> = None;
    loop {
        let deadline = active.deadline(&ctx.config);
        let failure = tokio::select! {
            msg = miner.read() => {
                match active.miner_message(&ctx, msg?) {
                    Outgoing::ToMiner(reply) => { miner.send(&reply).await?; continue }
                    Outgoing::ToPool(req) => match active.forward_request(&req, &ctx.config).await {
                        Ok(()) => continue,
                        Err(err) => err,
                    }
                }
            }
            msg = active.upstream.read() => {
                match msg {
                    Ok(msg) => {
                        active.last_received = Instant::now();
                        match answer_server_call(&mut active.upstream, &msg).await {
                            Ok(true) => continue,
                            Ok(false) => match active.pool_message(&ctx, msg) {
                                Ok(Some(reply)) => { miner.send(&reply).await?; continue }
                                Ok(None) => continue,
                                Err(e) => e,
                            },
                            Err(e) => e,
                        }
                    },
                    Err(e) => e,
                }
            }
            request = ctx.moves.recv() => {
                let Some(request) = request else { return Ok(()) };
                if staged.is_none() && request.expected_epoch == active.epoch && request.pool != active.pool &&
                    active.handshake.subscribe.is_some() && !active.has_pending_handshake() && ctx.try_pool(request.pool) {
                    staged = Some(Move {
                        pool: request.pool,
                        revision: active.handshake.revision,
                        opening: Box::pin(open(ctx.config.clone(), request.pool, active.handshake.clone(),
                            generation(ctx.id, active.epoch + 1),ctx.inlet().into())),
                    });
                } else { ctx.move_done() }
                continue;
            }
            prepared = async { staged.as_mut().expect("guarded by select").opening.as_mut().await }, if staged.is_some() => {
                let attempt = staged.take().expect("completed move");
                finish_probe(&ctx, attempt.pool, &prepared);
                match prepared {
                    Ok(next) if active.handshake.revision == attempt.revision && !active.has_pending_handshake() => {
                        active.drain_for_move(&ctx, &mut miner).await?;
                        active = Connection::activate(&ctx, attempt.pool, next, &mut miner).await?;
                    }
                    Ok(_) => debug!(session = ctx.id, "session changed during move"),
                    Err(e) => warn!(session = ctx.id, pool = %ctx.config.pools[attempt.pool].name, reason = %e, "move declined"),
                }
                ctx.move_done();
                continue;
            }
            _ = sleep_until(deadline) => {
                // A miner that never initiates a handshake should release its slot.
                if active.pending.is_empty() && active.handshake.workers.is_empty()
                    && (active.awaiting_miner_until.is_some_and(|at| Instant::now() >= at) || active.handshake.subscribe.is_none()) {
                    return Ok(())
                }
                if active.first_job_by.is_some_and(|at| Instant::now() >= at) {
                    anyhow::anyhow!("authorized pool did not issue a first job")
                } else { anyhow::anyhow!("pool response or idle timeout") }
            }
        };

        if let Some(attempt) = staged.take() {
            ctx.pool_cancelled(attempt.pool);
            ctx.move_done();
        }
        if failure.is::<crate::dial_guard::DialDeferred>() {
            // End the over-budget session without transferring its traffic
            // to the next healthy pool in the failover ring.
            ctx.pool_cancelled(active.pool);
            return Err(failure);
        }
        if failure.is::<Incompatible>() {
            ctx.pool_ok(active.pool)
        } else {
            ctx.pool_failed(active.pool)
        }
        ctx.offline();
        warn!(session = ctx.id, pool = %ctx.config.pools[active.pool].name, reason = %failure, "recovering pool connection");
        let incomplete = active.has_pending_handshake()
            || (active.handshake.subscribe.is_none()
                && (active.handshake.configure.is_some() || !active.handshake.workers.is_empty()));
        active.cancel_pending(&mut miner).await?;
        ensure!(
            !incomplete,
            "pool lost during miner handshake; resubscription required"
        );
        let preferred = (active.pool + 1) % ctx.config.pools.len();
        let epoch = active.epoch + 1;
        let handshake = std::mem::take(&mut active.handshake);
        drop(active);
        let (pool, next) =
            recover_while_connected(&mut miner, &ctx, preferred, &handshake, epoch).await?;
        active = Connection::activate(&ctx, pool, next, &mut miner).await?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Pool;
    use tokio::net::TcpListener;

    async fn socket_pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        (client, listener.accept().await.unwrap().0)
    }

    fn peer(socket: TcpStream) -> Wire {
        Wire::new(socket, 8192, Duration::from_secs(2)).unwrap()
    }

    fn test_pool(name: &str, address: std::net::SocketAddr) -> Pool {
        Pool {
            name: name.into(),
            address: address.to_string(),
            sv2_authority: None,
            target_hps: None,
        }
    }

    fn job() -> Value {
        notification(
            "mining.notify",
            json!([
                "test",
                "00".repeat(32),
                "ab",
                "cd",
                [],
                "20000000",
                "1b0404cb",
                "5f5e1000",
                true
            ]),
        )
    }

    async fn handshake_at_pool(pool: &mut Wire) {
        let subscribe = pool.read().await.unwrap();
        assert_eq!(subscribe["method"], "mining.subscribe");
        pool.send(&json!({"id":subscribe["id"],"result":[[],"ab",4]}))
            .await
            .unwrap();
        let authorize = pool.read().await.unwrap();
        assert_eq!(authorize["method"], "mining.authorize");
        pool.send(&json!({"id":authorize["id"],"result":true}))
            .await
            .unwrap();
    }

    async fn start_miner(miner: &mut Wire) {
        miner
            .send(&json!({"id":1,"method":"mining.subscribe","params":[]}))
            .await
            .unwrap();
        miner
            .send(&json!({"id":2,"method":"mining.authorize","params":["u","x"]}))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn cold_recovery_keeps_early_requests_and_partial_frames_in_order() {
        use tokio::io::AsyncWriteExt;
        timeout(Duration::from_secs(4), async {
            let reservation = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = reservation.local_addr().unwrap();
            drop(reservation);
            let registry = crate::state::Registry::new(Config {
                pools: vec![test_pool("late", addr)],
                retry_ms: 25,
                circuit_failures: 100,
                ..Config::default()
            });
            let ctx = registry.register("mine", 0).unwrap();
            let (mut client, socket) = socket_pair().await;
            let relay = tokio::spawn(run(socket, ctx));
            while registry.snapshot().pools[0].failures == 0 {
                sleep(Duration::from_millis(5)).await;
            }
            client
                .write_all(b"{\"id\":1,\"method\":\"mining.ping\",\"params\":[]}\n{\"id\":2,")
                .await
                .unwrap();
            let pool = TcpListener::bind(addr).await.unwrap();
            let mut up = peer(pool.accept().await.unwrap().0);
            assert_eq!(up.read().await.unwrap()["id"], 1);
            client
                .write_all(b"\"method\":\"mining.subscribe\",\"params\":[]}\n")
                .await
                .unwrap();
            assert_eq!(up.read().await.unwrap()["method"], "mining.subscribe");
            drop(client);
            let _ = relay.await.unwrap();
        })
        .await
        .expect("late pool never received complete buffered frames");
    }

    #[tokio::test]
    async fn miner_disconnect_cancels_initial_recovery_and_frees_only_slot() {
        timeout(Duration::from_secs(2), async {
            let reservation = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let registry = crate::state::Registry::new(Config {
                pools: vec![test_pool("offline", reservation.local_addr().unwrap())],
                circuit_failures: 1,
                retry_ms: 1000,
                upstream_idle_secs: 60,
                max_sessions: 1,
                ..Config::default()
            });
            drop(reservation);
            let (socket, mine) = socket_pair().await;
            let mut client = peer(mine);
            let relay = tokio::spawn(run(socket, registry.register("old", 0).unwrap()));
            while registry.snapshot().pools[0].failures == 0 {
                sleep(Duration::from_millis(2)).await;
            }
            client
                .send(&json!({"method":"mining.subscribe","params":[],"id":1}))
                .await
                .unwrap();
            drop(client);
            assert!(relay.await.unwrap().is_err());
            assert!(registry.register("replacement", 0).is_some());
        })
        .await
        .expect("disconnected miner retained slot through pool recovery");
    }

    #[tokio::test]
    async fn miner_disconnect_during_failover_cancels_candidate_socket() {
        timeout(Duration::from_secs(3), async {
            let primary = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let backup = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let registry = crate::state::Registry::new(Config {
                pools: vec![
                    test_pool("primary", primary.local_addr().unwrap()),
                    test_pool("backup", backup.local_addr().unwrap()),
                ],
                max_sessions: 1,
                ..Config::default()
            });
            let (socket, down) = socket_pair().await;
            let mut miner = peer(down);
            let relay = tokio::spawn(run(socket, registry.register("mine", 0).unwrap()));
            start_miner(&mut miner).await;
            let mut pool = peer(primary.accept().await.unwrap().0);
            handshake_at_pool(&mut pool).await;
            pool.send(&job()).await.unwrap();
            for _ in 0..3 {
                miner.read().await.unwrap();
            }
            drop(pool);
            let mut fallback = peer(backup.accept().await.unwrap().0);
            assert_eq!(fallback.read().await.unwrap()["method"], "mining.subscribe");
            drop(miner);
            assert!(relay.await.unwrap().is_err());
            assert!(registry.register("next", 0).is_some());
            assert!(fallback.read().await.is_err());
        })
        .await
        .expect("disconnected miner kept an active replay");
    }

    #[tokio::test]
    async fn noisy_pool_without_work_fails_over_after_first_authorization() {
        timeout(Duration::from_secs(3), async {
            let primary = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let backup = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let registry = crate::state::Registry::new(Config {
                pools: vec![
                    test_pool("primary", primary.local_addr().unwrap()),
                    test_pool("backup", backup.local_addr().unwrap()),
                ],
                io_timeout_ms: 200,
                upstream_idle_secs: 60,
                ..Config::default()
            });
            let (socket, down) = socket_pair().await;
            let mut miner = peer(down);
            let relay = tokio::spawn(run(socket, registry.register("mine", 0).unwrap()));
            start_miner(&mut miner).await;
            let mut pool = peer(primary.accept().await.unwrap().0);
            handshake_at_pool(&mut pool).await;
            let ticker = tokio::spawn(async move {
                while pool
                    .send(&notification("mining.set_difficulty", json!([16])))
                    .await
                    .is_ok()
                {
                    sleep(Duration::from_millis(10)).await;
                }
            });
            let mut fallback = peer(backup.accept().await.unwrap().0);
            handshake_at_pool(&mut fallback).await;
            fallback.send(&job()).await.unwrap();
            loop {
                if miner.read().await.unwrap()["method"] == "mining.notify" {
                    break;
                }
            }
            assert_eq!(registry.snapshot().sessions[0].pool, "backup");
            drop(miner);
            let _ = relay.await;
            ticker.await.unwrap();
        })
        .await
        .expect("upstream traffic hid the missing first job");
    }

    #[tokio::test]
    async fn recovering_with_one_pending_slot_keeps_latest_work_and_rejects_buffered_stale_share() {
        timeout(Duration::from_secs(3), async {
            let primary=TcpListener::bind("127.0.0.1:0").await.unwrap();
            let backup=TcpListener::bind("127.0.0.1:0").await.unwrap();
            let registry=crate::state::Registry::new(Config {pools:vec![test_pool("primary",primary.local_addr().unwrap()),test_pool("backup",backup.local_addr().unwrap())],max_pending:1,..Config::default()});
            let (socket,down)=socket_pair().await;
            let mut miner=peer(down);
            let relay=tokio::spawn(run(socket, registry.register("mine",0).unwrap()));
            let mut pool=peer(primary.accept().await.unwrap().0);
            miner.send(&json!({"id":1,"method":"mining.subscribe","params":[]})).await.unwrap();
            let sub=pool.read().await.unwrap();
            pool.send(&json!({"id":sub["id"],"result":[[],"ab",4]})).await.unwrap();
            miner.read().await.unwrap();
            miner.send(&json!({"id":2,"method":"mining.authorize","params":["u","x"]})).await.unwrap();
            let auth=pool.read().await.unwrap();
            pool.send(&json!({"id":auth["id"],"result":true})).await.unwrap();
            pool.send(&job()).await.unwrap();
            miner.read().await.unwrap();
            let old=miner.read().await.unwrap();
            drop(pool);

            let mut fallback=peer(backup.accept().await.unwrap().0);
            let sub=fallback.read().await.unwrap();
            let share = |id,job_id:&Value| json!({"method":"mining.submit","id":id,"params":["u",job_id,"01020304","00000001","00000002"]});
            miner.send(&share(3,&old["params"][0])).await.unwrap();
            // The pool publishes work even before the subscribe reply.
            for n in 1..=16 {
                let mut next=job();
                next["params"][0]=json!(n.to_string());
                fallback.send(&notification("mining.set_difficulty",json!([n]))).await.unwrap();
                fallback.send(&next).await.unwrap();
            }
            fallback.send(&json!({"id":sub["id"],"result":[[],"ff",4]})).await.unwrap();
            let auth=fallback.read().await.unwrap();
            fallback.send(&json!({"id":auth["id"],"result":true})).await.unwrap();
            let difficulty=miner.read().await.unwrap();
            assert_eq!(difficulty["params"],json!([16]));
            let latest=miner.read().await.unwrap();
            assert_eq!(latest["method"],"mining.notify");
            let stale=miner.read().await.unwrap();
            assert_eq!((stale["id"].as_u64(),stale["error"][0].as_u64()),(Some(3),Some(21)));
            miner.send(&share(4,&latest["params"][0])).await.unwrap();
            let submit=fallback.read().await.unwrap();
            assert_eq!(submit["params"][1],"16");
            fallback.send(&json!({"id":submit["id"],"result":true})).await.unwrap();
            assert_eq!(miner.read().await.unwrap()["result"],true);
            drop(miner);
            let _=relay.await;
        }).await.expect("recovery lost pending input or notification stream");
    }

    #[tokio::test]
    async fn later_authorizations_do_not_extend_job_deadline_or_invalidate_known_work() {
        let config = Config {
            pools: vec![test_pool("pool", "127.0.0.1:4311".parse().unwrap())],
            upstream_idle_secs: 1,
            io_timeout_ms: 10000,
            ..Config::default()
        };
        let registry = crate::state::Registry::new(config);
        let ctx = registry.register("mine", 0).unwrap();
        let (up, down) = socket_pair().await;
        let mut miner = peer(down);
        let mut active = Connection::activate(
            &ctx,
            0,
            Prepared {
                upstream: peer(up),
                work: Work::default(),
                handshake: Handshake::default(),
                notices: vec![],
            },
            &mut miner,
        )
        .await
        .unwrap();
        let subscribe = json!({"id":1,"method":"mining.subscribe","params":[]});
        assert!(matches!(
            active.miner_message(&ctx, subscribe),
            Outgoing::ToPool(_)
        ));
        active
            .pool_message(&ctx, json!({"id":1,"result":[[],"ab",4]}))
            .unwrap();
        let auth = json!({"id":2,"method":"mining.authorize","params":["u","x"]});
        let authorize = |active: &mut Connection| {
            assert!(matches!(
                active.miner_message(&ctx, auth.clone()),
                Outgoing::ToPool(_)
            ));
            active
                .pool_message(&ctx, json!({"id":2,"result":true}))
                .unwrap();
        };
        authorize(&mut active);
        let deadline = active.first_job_by.unwrap();
        assert!(deadline.saturating_duration_since(Instant::now()) <= Duration::from_secs(1));
        sleep(Duration::from_millis(5)).await;
        authorize(&mut active);
        assert_eq!(active.first_job_by, Some(deadline));
        active.pool_message(&ctx, job()).unwrap();
        authorize(&mut active);
        assert_eq!(active.first_job_by, None);
    }

    #[tokio::test]
    async fn worker_replay_pipelines_wan_batches_and_accepts_reversed_acks() {
        timeout(Duration::from_secs(3), async {
            let (a, b) = socket_pair().await;
            let mut route = peer(a);
            let mut remote = peer(b);
            let workers: Vec<_> = (0..96)
                .map(
                    |i| json!({"id":7,"method":"mining.authorize","params":[format!("u.{i}"),"x"]}),
                )
                .collect();
            let receiver = tokio::spawn(async move {
                let mut used = HashSet::new();
                for _ in 0..3 {
                    let mut batch = Vec::new();
                    for _ in 0..32 {
                        let request = remote.read().await.unwrap();
                        assert!(used.insert(request["id"].clone()));
                        batch.push(request["id"].clone());
                    }
                    // Delay one network round trip per window.
                    sleep(Duration::from_millis(35)).await;
                    for id in batch.into_iter().rev() {
                        remote.send(&json!({"id":id,"result":true})).await.unwrap();
                    }
                }
            });
            replay_workers(
                &mut route,
                &workers,
                Duration::from_millis(250),
                true,
                |_| Ok(true),
            )
            .await
            .unwrap();
            receiver.await.unwrap();
        })
        .await
        .expect("worker replay serialized dependent network round trips");
    }

    #[tokio::test]
    async fn recovery_restores_workers_and_negotiated_mask_with_interleaved_jobs() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = Arc::new(Config {
            pools: vec![Pool {
                name: "test".into(),
                address: listener.local_addr().unwrap().to_string(),
                sv2_authority: None,
                target_hps: None,
            }],
            ..Config::default()
        });
        let mut hs = Handshake::default();
        let mut original = Work::default();
        let config_req = json!({"method":"mining.configure","id":9,"params":[["version-rolling"],{"version-rolling.mask":"1fffe000","version-rolling.min-bit-count":2}]});
        let config_result = json!({"version-rolling":true,"version-rolling.mask":"0fffe000"});
        hs.record(
            config_req.clone(),
            &mut json!({"id":9,"result":config_result}),
            &mut original,
        )
        .unwrap();
        hs.record(
            json!({"method":"mining.subscribe","id":7,"params":["proxy","previous-pool-sub-id"]}),
            &mut json!({"id":7,"result":[[], "1234", 2]}),
            &mut original,
        )
        .unwrap();
        let update = json!({"method":"mining.configure","id":9,"params":[["minimum-difficulty"],{"minimum-difficulty.value":2048}]});
        hs.record(
            update,
            &mut json!({"id":9,"result":{"minimum-difficulty":true}}),
            &mut original,
        )
        .unwrap();
        for worker in ["w.a", "w.b"] {
            hs.record(
                json!({"method":"mining.authorize","id":11,"params":[worker,"x"]}),
                &mut json!({"id":11,"result":true}),
                &mut original,
            )
            .unwrap();
        }

        let pool = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut wire = Wire::new(socket, 8192, Duration::from_secs(2)).unwrap();
            let config = wire.read().await.unwrap();
            assert_eq!(
                config["params"][0],
                json!(["version-rolling", "minimum-difficulty"])
            );
            assert_eq!(
                config["params"][1]["version-rolling.mask"],
                config_req["params"][1]["version-rolling.mask"]
            );
            assert_eq!(config["params"][1]["minimum-difficulty.value"], 2048);
            wire.send(&json!({"id":config["id"],"result":{"version-rolling":true,"version-rolling.mask":"07ffe000","minimum-difficulty":true}})).await.unwrap();
            let sub = wire.read().await.unwrap();
            assert_eq!(sub["params"], json!(["proxy"]));
            wire.send(&json!({"id":sub["id"],"result":[[], "beef", 3]}))
                .await
                .unwrap();
            let a = wire.read().await.unwrap();
            let b = wire.read().await.unwrap();
            assert_eq!(a["params"][0], "w.a");
            assert_eq!(b["params"][0], "w.b");
            assert_ne!(a["id"], b["id"]);
            wire.send(&notification("mining.set_difficulty", json!([42])))
                .await
                .unwrap();
            wire.send(&notification(
                "mining.notify",
                json!([
                    "job",
                    "00".repeat(32),
                    "aa",
                    "bb",
                    [],
                    "20000000",
                    "1b0404cb",
                    "5f5e1000",
                    false
                ]),
            ))
            .await
            .unwrap();
            wire.send(&json!({"id":b["id"],"result":true}))
                .await
                .unwrap();
            wire.send(&json!({"id":a["id"],"result":true}))
                .await
                .unwrap();
        });
        let registry = crate::state::Registry::new((*config).clone());
        let ctx = registry.register("asic", 0).unwrap();
        let (pool_id, ready) = timeout(Duration::from_secs(3), recover(&ctx, 0, &hs, 42))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(pool_id, 0);
        assert_eq!(
            ready.handshake.configure.as_ref().unwrap().1["version-rolling.mask"],
            "07ffe000"
        );
        pool.await.unwrap();
        assert_eq!(
            ready.notices[0],
            notification("mining.set_version_mask", json!(["07ffe000"]))
        );
        let job = ready.notices.last().unwrap();
        assert_eq!(job["params"][2], "aabeef00");
        assert_eq!(job["params"][8], true);
        let mut submit = json!({"method":"mining.submit","params":["w.b",job["params"][0],"0102","11223344","55667788","00002000"]});
        assert_eq!(ready.work.submit(&mut submit).unwrap(), 42.0);
        assert_eq!(
            submit["params"],
            json!(["w.b", "job", "000102", "11223344", "55667788", "00002000"])
        );
    }
    #[tokio::test]
    async fn move_to_pool_without_jobs_keeps_serving_the_original_pool() {
        check_unready_destination(false).await
    }

    #[tokio::test]
    async fn malformed_first_job_does_not_replace_a_healthy_pool() {
        check_unready_destination(true).await
    }

    async fn check_unready_destination(send_invalid_job: bool) {
        use crate::{rpc, state::Registry};
        use tokio::sync::oneshot;

        async fn authorize(listener: TcpListener) -> Wire {
            let (socket, _) = listener.accept().await.unwrap();
            let mut wire = Wire::new(socket, 8192, Duration::from_secs(2)).unwrap();
            let sub = wire.read().await.unwrap();
            wire.send(&json!({"id":sub["id"],"result":[[], "11", 4]}))
                .await
                .unwrap();
            let auth = wire.read().await.unwrap();
            wire.send(&json!({"id":auth["id"],"result":true}))
                .await
                .unwrap();
            wire
        }

        let primary = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let fallback = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cfg = Config {
            pools: vec![
                Pool {
                    name: "primary".into(),
                    address: primary.local_addr().unwrap().to_string(),
                    sv2_authority: None,
                    target_hps: None,
                },
                Pool {
                    name: "no-jobs".into(),
                    address: fallback.local_addr().unwrap().to_string(),
                    sv2_authority: None,
                    target_hps: None,
                },
            ],
            io_timeout_ms: 1000,
            ..Config::default()
        };
        let registry = Registry::new(cfg);
        let ctx = registry.register("asic", 0).unwrap();
        let id = ctx.id;
        let inlet = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let socket = TcpStream::connect(inlet.local_addr().unwrap())
            .await
            .unwrap();
        let mut miner = Wire::new(socket, 8192, Duration::from_secs(2)).unwrap();
        let (socket, _) = inlet.accept().await.unwrap();
        let relay = tokio::spawn(run(socket, ctx));
        let (authorised, replayed) = oneshot::channel();
        let (release, old_share_confirmed) = oneshot::channel();
        let healthy = tokio::spawn(async move {
            let mut wire = authorize(primary).await;
            wire.send(&notification(
                "mining.notify",
                json!([
                    "original",
                    "00".repeat(32),
                    "aa",
                    "bb",
                    [],
                    "20000000",
                    "1b0404cb",
                    "5f5e1000",
                    true
                ]),
            ))
            .await
            .unwrap();
            for _ in 0..2 {
                let submit = wire.read().await.unwrap();
                assert_eq!(submit["params"][1], "original");
                wire.send(&json!({"id":submit["id"],"result":true}))
                    .await
                    .unwrap();
            }
            wire.read().await.is_err()
        });
        let stalled = tokio::spawn(async move {
            let mut wire = authorize(fallback).await;
            authorised.send(()).unwrap();
            old_share_confirmed.await.unwrap();
            if send_invalid_job {
                wire.send(&notification(
                    "mining.notify",
                    json!([
                        "broken",
                        "00".repeat(32),
                        "aa",
                        "bb",
                        ["wrong-merkle-hash"],
                        "20000000",
                        "1b0404cb",
                        "5f5e1000",
                        true
                    ]),
                ))
                .await
                .unwrap();
            }
            wire.read().await.is_err()
        });

        timeout(Duration::from_secs(6), async {
            miner.send(&json!({"method":"mining.subscribe","params":[],"id":1})).await.unwrap();
            miner.read().await.unwrap();
            miner.send(&json!({"method":"mining.authorize","params":["u","x"],"id":2})).await.unwrap();
            miner.read().await.unwrap();
            let job = miner.read().await.unwrap();
            assert!(registry.queue_move(&rpc::MoveCommand { session_id: id, pool:"no-jobs".into(),expected_epoch:1 }).is_ok());
            replayed.await.unwrap();
            let share = json!({"method":"mining.submit","id":7,"params":["u",job["params"][0],"01020304","00000001","00000002"]});
            miner.send(&share).await.unwrap();
            assert_eq!(miner.read().await.unwrap()["result"],true);
            assert!(registry.snapshot().sessions[0].move_pending);
            release.send(()).unwrap();
            assert!(stalled.await.unwrap());
            while registry.snapshot().sessions[0].move_pending {
                tokio::task::yield_now().await;
            }
            assert_eq!(registry.snapshot().sessions[0].epoch,1);
            miner.send(&share).await.unwrap();
            assert_eq!(miner.read().await.unwrap()["result"],true);
            drop(miner);
            let _ = relay.await.unwrap();
            assert!(healthy.await.unwrap());
        }).await.expect("move/drop deadline");
    }
}
