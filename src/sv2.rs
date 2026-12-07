//! One authenticated upstream connection per native downstream. Channel and
//! job IDs remain scoped to that pair for their entire lifetime.
use std::{
    collections::VecDeque,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use common_messages_sv2 as common;
use key_utils::{Secp256k1PublicKey, Secp256k1SecretKey};
use mining_sv2 as mining;
use tokio::{
    net::TcpStream,
    time::{Instant, sleep_until, timeout},
};

use crate::{
    config::Config,
    state::SessionHandle,
    sv2_transport::{self, Connection, Frame},
};

#[path = "sv2_health.rs"]
mod health;

pub(crate) const CHANNEL: u16 = 0x8000;

pub(crate) fn decode<'a, T: binary_sv2::Deserialize<'a>>(payload: &'a mut [u8]) -> Result<T> {
    binary_sv2::from_bytes(payload).map_err(|e| anyhow::anyhow!("invalid SV2 message: {e:?}"))
}

pub(crate) fn frame<T: binary_sv2::Serialize + binary_sv2::GetSize>(
    msg_type: u8,
    extension_type: u16,
    message: T,
) -> Result<Frame> {
    Ok(Frame {
        extension_type,
        msg_type,
        payload: binary_sv2::to_bytes(message)
            .map_err(|e| anyhow::anyhow!("encoding SV2 message: {e:?}"))?,
    })
}

pub(crate) async fn upstream(
    cfg: &std::sync::Arc<Config>,
    pool: usize,
    inlet: &str,
) -> Result<Connection> {
    let key = cfg.pools[pool]
        .sv2_authority
        .context("pool requires a configured SV2 authority")?;
    let permit = crate::admission::Route::reserve(cfg.clone(), pool, inlet).await?;
    let socket = timeout(
        Duration::from_millis(cfg.connect_timeout_ms),
        cfg.connect_pool(pool),
    )
    .await
    .context("SV2 pool connect timeout")??;
    permit.charge(noise_sv2::ELLSWIFT_ENCODING_SIZE).await?;
    let mut up = sv2_transport::connect(
        permit.attach(socket)?,
        &key.into_bytes(),
        cfg.max_sv2_payload,
        Duration::from_millis(cfg.io_timeout_ms),
    )
    .await?;
    up.writer.permit = Some(permit);
    Ok(up)
}

pub(crate) fn check_setup_success(reply: &mut Frame) -> Result<common::SetupConnectionSuccess> {
    ensure!(
        reply.extension_type == 0
            && reply.msg_type == common::MESSAGE_TYPE_SETUP_CONNECTION_SUCCESS,
        "SV2 pool declined setup"
    );
    let ack: common::SetupConnectionSuccess = decode(&mut reply.payload)?;
    ensure!(ack.used_version == 2, "pool negotiated unsupported version");
    Ok(ack)
}

pub(crate) async fn native(socket: TcpStream, ctx: SessionHandle, secret: &[u8; 32]) -> Result<()> {
    let cfg = &ctx.config;
    let budget = Duration::from_millis(cfg.io_timeout_ms);
    let mut miner = sv2_transport::accept(socket, secret, cfg.max_sv2_payload, budget).await?;
    let mut setup = timeout(budget, miner.reader.read())
        .await
        .context("miner setup timeout")??;
    ensure!(
        setup.extension_type == 0 && setup.msg_type == common::MESSAGE_TYPE_SETUP_CONNECTION,
        "expected SetupConnection"
    );
    let setup_error =
        if setup.payload.first().copied() != Some(common::Protocol::MiningProtocol as u8) {
            Some(common::ERROR_CODE_SETUP_CONNECTION_UNSUPPORTED_PROTOCOL)
        } else {
            let request: common::SetupConnection = decode(&mut setup.payload)?;
            (request.min_version > 2 || request.max_version < 2)
                .then_some(common::ERROR_CODE_SETUP_CONNECTION_PROTOCOL_VERSION_MISMATCH)
        };
    if let Some(code) = setup_error {
        let rejection = common::SetupConnectionError {
            flags: 0,
            error_code: binary_sv2::Str0255::new(code.as_bytes())
                .expect("short constant error code"),
        };
        miner
            .writer
            .send(&frame(
                common::MESSAGE_TYPE_SETUP_CONNECTION_ERROR,
                0,
                rejection,
            )?)
            .await?;
        bail!("native inlet declined setup: {code}");
    }
    let mut rejected = None;
    let mut early = VecDeque::new();
    let mut early_payload_bytes = 0;
    for offset in 0..cfg.pools.len() {
        let pool = (ctx.initial_pool + offset) % cfg.pools.len();
        if cfg.pools[pool].sv2_authority.is_none() || !ctx.try_pool(pool) {
            continue;
        }
        let attempt = async {
            let mut up = upstream(cfg, pool, ctx.inlet()).await?;
            up.writer.send(&setup).await?;
            let reply = timeout(budget, up.reader.read())
                .await
                .context("pool setup timeout")??;
            anyhow::Ok((up, reply))
        };
        tokio::pin!(attempt);
        let result = loop {
            tokio::select! {
                result = &mut attempt => break result,
                input = miner.reader.read() => {
                    let msg = input.context("miner left before SV2 setup completed")?;
                    early_payload_bytes += msg.payload.len();
                    ensure!(early.len() < cfg.max_pending && early_payload_bytes <= cfg.max_sv2_payload,
                        "early native miner input exceeds setup buffer limit");
                    early.push_back(msg);
                }
            }
        };
        let (mut up, mut reply) = match result {
            Ok(pair) => pair,
            Err(error) if error.is::<crate::dial_guard::DialDeferred>() => {
                ctx.pool_cancelled(pool);
                continue;
            }
            Err(error) => {
                tracing::debug!(pool=%cfg.pools[pool].name, %error, "SV2 upstream unavailable");
                ctx.pool_failed(pool);
                continue;
            }
        };
        if reply.extension_type == 0
            && reply.msg_type == common::MESSAGE_TYPE_SETUP_CONNECTION_ERROR
        {
            rejected = Some(reply);
            ctx.pool_cancelled(pool);
            continue;
        }
        if check_setup_success(&mut reply).is_err() {
            ctx.pool_failed(pool);
            continue;
        }
        miner.writer.send(&reply).await?;
        ctx.route(pool);
        let mut submits = NativeSubmits {
            pending: 0,
            unresolved: ctx.unresolved_counter(pool),
        };
        let idle = Duration::from_secs(cfg.upstream_idle_secs);
        let mut idle_by = Instant::now() + idle;
        let mut probe = Some(health::FirstWork::default());
        loop {
            let deadline = probe
                .as_ref()
                .and_then(|p| p.deadline)
                .map_or(idle_by, |due| due.min(idle_by));
            tokio::select! {
                _ = sleep_until(deadline) => {
                    if probe.as_ref().is_none_or(|p| p.deadline.is_some()) { ctx.pool_failed(pool); }
                    bail!("SV2 pool idle or first-work timeout");
                }
                input = async {
                    match early.pop_front() {
                        Some(msg) => Ok(msg),
                        None => miner.reader.read().await,
                    }
                } => {
                    let mut msg = input?;
                    if let Some(first) = &mut probe {
                        first.miner_message(&mut msg, budget.min(idle), cfg.max_pending)?;
                    }
                    up.writer.send_on_write(&msg, || submits.writing(&msg)).await.inspect_err(|error| {
                        if error.is::<crate::dial_guard::DialDeferred>() {
                            ctx.pool_cancelled(pool);
                        } else {
                            ctx.pool_failed(pool);
                        }
                    })?;
                }
                input = up.reader.read() => {
                    let mut msg = input.inspect_err(|_| ctx.pool_failed(pool))?;
                    idle_by = Instant::now() + idle;
                    // A fresh miner connection re-authenticates both hops using the configured pins.
                    if msg.extension_type == 0 && msg.msg_type == common::MESSAGE_TYPE_RECONNECT { return Ok(()); }
                    if let Some(first) = &mut probe
                        && first.pool_message(&mut msg, cfg.max_pending).inspect_err(|_| ctx.pool_failed(pool))? {
                        ctx.pool_ok(pool);
                        probe = None;
                    }
                    submits.record_reply(&mut msg, &ctx).inspect_err(|_| ctx.pool_failed(pool))?;
                    miner.writer.send(&msg).await?;
                }
            }
        }
    }
    if let Some(reply) = rejected {
        miner.writer.send(&reply).await?;
    }
    bail!("no compatible SV2 pool available")
}

// A native connection owns its channels for its entire lifetime. Counting at that
// boundary also handles a late ACK crossing a channel close without retaining channel IDs.
struct NativeSubmits {
    pending: u64,
    unresolved: Arc<AtomicU64>,
}

impl NativeSubmits {
    fn writing(&mut self, msg: &Frame) {
        if msg.extension_type == CHANNEL
            && matches!(
                msg.msg_type,
                mining::MESSAGE_TYPE_SUBMIT_SHARES_STANDARD
                    | mining::MESSAGE_TYPE_SUBMIT_SHARES_EXTENDED
            )
        {
            self.pending = self.pending.saturating_add(1);
        }
    }

    fn record_reply(&mut self, msg: &mut Frame, ctx: &SessionHandle) -> Result<()> {
        match (msg.extension_type, msg.msg_type) {
            (CHANNEL, mining::MESSAGE_TYPE_SUBMIT_SHARES_SUCCESS) => {
                let ack: mining::SubmitSharesSuccess = decode(&mut msg.payload)?;
                self.pending = self
                    .pending
                    .saturating_sub(u64::from(ack.new_submits_accepted_count));
                if ack.new_submits_accepted_count != 0 {
                    ctx.accepted_batch(ack.new_submits_accepted_count, ack.new_shares_sum as f64);
                }
            }
            (CHANNEL, mining::MESSAGE_TYPE_SUBMIT_SHARES_ERROR) => {
                let _: mining::SubmitSharesError = decode(&mut msg.payload)?;
                self.pending = self.pending.saturating_sub(1);
                ctx.rejected();
            }
            _ => {}
        }
        Ok(())
    }
}

impl Drop for NativeSubmits {
    fn drop(&mut self) {
        if self.pending != 0 {
            self.unresolved.fetch_add(self.pending, Ordering::Relaxed);
        }
    }
}

pub fn keygen(path: &Path) -> Result<String> {
    use std::{fs::OpenOptions, io::Write};
    let mut options = OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let secret = Secp256k1SecretKey(secp256k1::SecretKey::new(&mut secp256k1::rand::thread_rng()));
    let mut file = options
        .open(path)
        .context("creating a new SV2 authority file")?;
    writeln!(file, "{secret}")?;
    file.sync_all()?;
    Ok(Secp256k1PublicKey::from(secret).to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancelling_a_native_session_counts_only_mining_submits() {
        let unresolved = Arc::new(AtomicU64::new(0));
        let metric = unresolved.clone();
        let (ready, tracked) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            let mut submits = NativeSubmits {
                pending: 0,
                unresolved: metric,
            };
            for (extension_type, msg_type) in [
                (CHANNEL, mining::MESSAGE_TYPE_SUBMIT_SHARES_STANDARD),
                (CHANNEL, mining::MESSAGE_TYPE_SUBMIT_SHARES_EXTENDED),
                (CHANNEL | 1, mining::MESSAGE_TYPE_SUBMIT_SHARES_STANDARD),
                (CHANNEL, mining::MESSAGE_TYPE_CLOSE_CHANNEL),
            ] {
                submits.writing(&Frame {
                    extension_type,
                    msg_type,
                    payload: vec![],
                });
            }
            ready.send(()).unwrap();
            std::future::pending::<()>().await;
        });
        tracked.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(unresolved.load(Ordering::Relaxed), 2);
    }
}
