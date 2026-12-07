//! Observe the opening of a native mining session without altering its frames.
use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};

use anyhow::{Result, ensure};
use mining_sv2 as m;
use tokio::time::Instant;

use super::{CHANNEL, Frame, decode};

#[derive(Default)]
pub(super) struct FirstWork {
    requests: HashSet<u32>,
    groups: HashMap<u32, u32>,
    futures: HashSet<(u32, u32)>,
    pub deadline: Option<Instant>,
}

impl FirstWork {
    pub fn miner_message(&mut self, msg: &mut Frame, budget: Duration, cap: usize) -> Result<()> {
        let request = match (msg.extension_type, msg.msg_type) {
            (CHANNEL, m::MESSAGE_TYPE_CLOSE_CHANNEL) => {
                let close: m::CloseChannel = decode(&mut msg.payload)?;
                self.groups.retain(|channel, group| {
                    *channel != close.channel_id && *group != close.channel_id
                });
                if self.requests.is_empty() && self.groups.is_empty() {
                    self.deadline = None;
                    self.futures.clear();
                }
                return Ok(());
            }
            (0, m::MESSAGE_TYPE_OPEN_STANDARD_MINING_CHANNEL) => {
                decode::<m::OpenStandardMiningChannel>(&mut msg.payload)?.request_id
            }
            (0, m::MESSAGE_TYPE_OPEN_EXTENDED_MINING_CHANNEL) => {
                decode::<m::OpenExtendedMiningChannel>(&mut msg.payload)?.request_id
            }
            _ => return Ok(()),
        };
        ensure!(
            self.requests.len() < cap,
            "too many native channel opens awaiting a response"
        );
        ensure!(
            self.requests.insert(request),
            "duplicate pending native channel request"
        );
        self.deadline.get_or_insert_with(|| Instant::now() + budget);
        Ok(())
    }

    fn opened(&mut self, request: u32, channel: u32, group: u32, cap: usize) -> Result<()> {
        ensure!(
            self.requests.remove(&request),
            "unsolicited SV2 channel response"
        );
        ensure!(
            self.groups.len() < cap,
            "too many native channels awaiting first work"
        );
        self.groups.insert(channel, group);
        Ok(())
    }

    pub fn pool_message(&mut self, msg: &mut Frame, cap: usize) -> Result<bool> {
        let bytes = &mut msg.payload;
        match (msg.extension_type, msg.msg_type) {
            (0, m::MESSAGE_TYPE_OPEN_STANDARD_MINING_CHANNEL_SUCCESS) => {
                let a: m::OpenStandardMiningChannelSuccess = decode(bytes)?;
                self.opened(a.request_id, a.channel_id, a.group_channel_id, cap)?;
            }
            (0, m::MESSAGE_TYPE_OPEN_EXTENDED_MINING_CHANNEL_SUCCESS) => {
                let a: m::OpenExtendedMiningChannelSuccess = decode(bytes)?;
                self.opened(a.request_id, a.channel_id, a.group_channel_id, cap)?;
            }
            (0, m::MESSAGE_TYPE_OPEN_MINING_CHANNEL_ERROR) => {
                let a: m::OpenMiningChannelError = decode(bytes)?;
                ensure!(
                    self.requests.remove(&a.request_id),
                    "unsolicited SV2 channel error"
                );
                // A worker the pool declines never creates an obligation to issue it a job.
                if self.requests.is_empty() && self.groups.is_empty() {
                    self.deadline = None;
                }
            }
            (0, m::MESSAGE_TYPE_SET_GROUP_CHANNEL) => {
                let g: m::SetGroupChannel = decode(bytes)?;
                for id in g.channel_ids.as_slice() {
                    if let Some(group) = self.groups.get_mut(id) {
                        *group = g.group_channel_id;
                    }
                }
            }
            (CHANNEL, m::MESSAGE_TYPE_NEW_MINING_JOB) => {
                let job: m::NewMiningJob = decode(bytes)?;
                if job.is_future() {
                    self.future(job.channel_id, job.job_id, cap)?;
                }
            }
            (CHANNEL, m::MESSAGE_TYPE_NEW_EXTENDED_MINING_JOB) => {
                let job: m::NewExtendedMiningJob = decode(bytes)?;
                if job.is_future() {
                    self.future(job.channel_id, job.job_id, cap)?;
                }
            }
            (CHANNEL, m::MESSAGE_TYPE_MINING_SET_NEW_PREV_HASH) => {
                let prev: m::SetNewPrevHash = decode(bytes)?;
                // A group activation may select a job sent directly to a member (and vice versa).
                return Ok(self.groups.iter().any(|(channel, group)| {
                    [*channel, *group].contains(&prev.channel_id)
                        && (self.futures.contains(&(*channel, prev.job_id))
                            || self.futures.contains(&(*group, prev.job_id)))
                }));
            }
            _ => {}
        }
        Ok(false)
    }

    fn future(&mut self, channel: u32, job: u32, cap: usize) -> Result<()> {
        if !self.groups.contains_key(&channel) && !self.groups.values().any(|id| *id == channel) {
            // A downstream CloseChannel can cross work already sent by the pool.
            return Ok(());
        }
        ensure!(
            self.futures.contains(&(channel, job)) || self.futures.len() < cap,
            "too many native future jobs before first work"
        );
        self.futures.insert((channel, job));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::{Config, Pool},
        state::Registry,
        sv2::{self, frame},
        sv2_transport::{self, Connection},
    };
    use binary_sv2::{B032, Str0255, Sv2Option, U256};
    use common_messages_sv2 as c;
    use key_utils::Secp256k1SecretKey;
    use tokio::{
        net::{TcpListener, TcpStream},
        time::{sleep, timeout},
    };

    const SECRET: [u8; 32] = [8; 32];
    const WAIT: Duration = Duration::from_secs(8);
    const CID: u32 = 19;
    const GID: u32 = 23;
    const JOB: u32 = 101;

    async fn pair() -> (TcpStream, TcpStream) {
        let local = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (a, b) = tokio::join!(
            TcpStream::connect(local.local_addr().unwrap()),
            local.accept()
        );
        (a.unwrap(), b.unwrap().0)
    }

    fn setup(protocol: c::Protocol, min_version: u16) -> Frame {
        let empty = Str0255::new(b"").unwrap();
        frame(
            c::MESSAGE_TYPE_SETUP_CONNECTION,
            0,
            c::SetupConnection {
                protocol,
                min_version,
                max_version: min_version,
                flags: 1,
                endpoint_host: Str0255::new(b"pool").unwrap(),
                endpoint_port: 3336,
                vendor: Str0255::new(b"test").unwrap(),
                firmware: empty,
                device_id: empty,
                hardware_version: empty,
            },
        )
        .unwrap()
    }

    async fn pool_open(listener: &TcpListener) -> Connection {
        let (socket, _) = listener.accept().await.unwrap();
        let mut pool = sv2_transport::accept(socket, &SECRET, 2048, WAIT)
            .await
            .unwrap();
        assert_eq!(
            pool.reader.read().await.unwrap().msg_type,
            c::MESSAGE_TYPE_SETUP_CONNECTION
        );
        pool.writer
            .send(
                &frame(
                    c::MESSAGE_TYPE_SETUP_CONNECTION_SUCCESS,
                    0,
                    c::SetupConnectionSuccess {
                        used_version: 2,
                        flags: 0,
                    },
                )
                .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            pool.reader.read().await.unwrap().msg_type,
            m::MESSAGE_TYPE_OPEN_STANDARD_MINING_CHANNEL
        );
        pool
    }

    async fn future_job(pool: &mut Connection) {
        let zero = [0; 32];
        let opened = m::OpenStandardMiningChannelSuccess {
            request_id: 0,
            channel_id: CID,
            group_channel_id: GID,
            target: U256::new(&[1; 32]).unwrap(),
            extranonce_prefix: B032::new(&[]).unwrap(),
        };
        pool.writer
            .send(
                &frame(
                    m::MESSAGE_TYPE_OPEN_STANDARD_MINING_CHANNEL_SUCCESS,
                    0,
                    opened,
                )
                .unwrap(),
            )
            .await
            .unwrap();
        let job = m::NewMiningJob {
            channel_id: CID,
            job_id: JOB,
            ntime_start: Sv2Option::new(None),
            version: 0x20000000,
            merkle_root: U256::new(&zero).unwrap(),
        };
        pool.writer
            .send(&frame(m::MESSAGE_TYPE_NEW_MINING_JOB, CHANNEL, job).unwrap())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn native_reconnections_skip_a_pool_with_setup_but_no_active_job() {
        timeout(WAIT, reconnect_miner()).await.unwrap();
    }

    async fn reconnect_miner() {
        let primary = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backup = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let key = Secp256k1SecretKey(secp256k1::SecretKey::from_slice(&SECRET).unwrap()).into();
        let pools = [("primary", &primary), ("backup", &backup)]
            .into_iter()
            .map(|(name, l)| Pool {
                name: name.into(),
                address: l.local_addr().unwrap().to_string(),
                target_hps: None,
                sv2_authority: Some(key),
            })
            .collect();
        let registry = Registry::new(Config {
            pools,
            io_timeout_ms: 250,
            circuit_failures: 2,
            upstream_idle_secs: 5,
            ..Config::default()
        });
        let failed = async {
            drop(pool_open(&primary).await);
            let mut pool = pool_open(&primary).await;
            future_job(&mut pool).await;
            let target = frame(
                m::MESSAGE_TYPE_SET_TARGET,
                CHANNEL,
                m::SetTarget {
                    channel_id: CID,
                    target: U256::new(&[1; 32]).unwrap(),
                },
            )
            .unwrap();
            loop {
                tokio::select! {
                    stopped = pool.reader.read() => { assert!(stopped.is_err()); break; }
                    _ = sleep(Duration::from_millis(25)) => { if pool.writer.send(&target).await.is_err() { break; } }
                }
            }
        };
        let healthy = async {
            let mut pool = pool_open(&backup).await;
            future_job(&mut pool).await;
            let prev = m::SetNewPrevHash {
                channel_id: GID,
                job_id: JOB,
                prev_hash: U256::new(&[3; 32]).unwrap(),
                ntime_start: 1700000000,
                nbits: 0x1d00ffff,
            };
            pool.writer
                .send(&frame(m::MESSAGE_TYPE_MINING_SET_NEW_PREV_HASH, CHANNEL, prev).unwrap())
                .await
                .unwrap();
            let _ = pool.reader.read().await;
        };
        let pin = sv2_transport::public_key(&SECRET).unwrap();
        let miners = async {
            for attempt in 0..3 {
                let (client, relay) = pair().await;
                let active = async {
                    let mut miner = sv2_transport::connect(client, &pin, 2048, WAIT)
                        .await
                        .unwrap();
                    miner
                        .writer
                        .send(&setup(c::Protocol::MiningProtocol, 2))
                        .await
                        .unwrap();
                    let open = m::OpenStandardMiningChannel {
                        request_id: 0,
                        user_identity: Str0255::new(b"worker").unwrap(),
                        nominal_hash_rate: 1e12,
                        max_target: U256::new(&[255; 32]).unwrap(),
                    };
                    miner
                        .writer
                        .send(
                            &frame(m::MESSAGE_TYPE_OPEN_STANDARD_MINING_CHANNEL, 0, open).unwrap(),
                        )
                        .await
                        .unwrap();
                    assert_eq!(
                        miner.reader.read().await.unwrap().msg_type,
                        c::MESSAGE_TYPE_SETUP_CONNECTION_SUCCESS
                    );
                    while let Ok(msg) = miner.reader.read().await {
                        if msg.msg_type == m::MESSAGE_TYPE_MINING_SET_NEW_PREV_HASH {
                            return true;
                        }
                    }
                    false
                };
                let (ready, _) = tokio::join!(
                    active,
                    sv2::native(relay, registry.register("native", 0).unwrap(), &SECRET)
                );
                assert_eq!(ready, attempt == 2);
                if attempt == 1 {
                    assert_eq!(registry.snapshot().pools[0].circuit, "open");
                }
            }
        };
        tokio::join!(failed, healthy, miners);
    }

    #[tokio::test]
    async fn miner_eof_during_a_stalled_upstream_handshake_releases_the_slot() {
        timeout(Duration::from_secs(2), async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let key = Secp256k1SecretKey(secp256k1::SecretKey::from_slice(&SECRET).unwrap()).into();
            let registry = Registry::new(Config {
                max_sessions: 1,
                io_timeout_ms: 30_000,
                pools: vec![Pool {
                    name: "slow".into(),
                    address: listener.local_addr().unwrap().to_string(),
                    sv2_authority: Some(key),
                    target_hps: None,
                }],
                ..Config::default()
            });
            let (client, relay) = pair().await;
            let ctx = registry.register("native", 0).unwrap();
            let started = tokio::sync::oneshot::channel();
            let stuck_pool = async {
                use tokio::io::AsyncReadExt;
                let mut socket = listener.accept().await.unwrap().0;
                let mut hello = [0; noise_sv2::ELLSWIFT_ENCODING_SIZE];
                socket.read_exact(&mut hello).await.unwrap();
                started.0.send(()).unwrap();
                let mut byte = [0];
                assert_eq!(socket.read(&mut byte).await.unwrap(), 0);
            };
            let client = async {
                let pin = sv2_transport::public_key(&SECRET).unwrap();
                let mut peer = sv2_transport::connect(client, &pin, 2048, WAIT)
                    .await
                    .unwrap();
                peer.writer
                    .send(&setup(c::Protocol::MiningProtocol, 2))
                    .await
                    .unwrap();
                started.1.await.unwrap();
            };
            let (_, _, outcome) =
                tokio::join!(client, stuck_pool, sv2::native(relay, ctx, &SECRET));
            assert!(outcome.is_err());
            assert!(registry.register("next", 0).is_some());
            assert_eq!(registry.snapshot().pools[0].failures, 0);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn rejected_local_setup_includes_the_protocol_error_code() {
        timeout(WAIT, async {
            let registry = Registry::new(Config::default());
            let pin = sv2_transport::public_key(&SECRET).unwrap();
            for (p, v, code) in [
                (
                    c::Protocol::TemplateDistributionProtocol,
                    2,
                    c::ERROR_CODE_SETUP_CONNECTION_UNSUPPORTED_PROTOCOL,
                ),
                (
                    c::Protocol::MiningProtocol,
                    3,
                    c::ERROR_CODE_SETUP_CONNECTION_PROTOCOL_VERSION_MISMATCH,
                ),
            ] {
                let (client, relay) = pair().await;
                let client = async {
                    let mut peer = sv2_transport::connect(client, &pin, 2048, WAIT)
                        .await
                        .unwrap();
                    peer.writer.send(&setup(p, v)).await.unwrap();
                    let mut answer = peer.reader.read().await.unwrap();
                    assert_eq!(answer.msg_type, c::MESSAGE_TYPE_SETUP_CONNECTION_ERROR);
                    let err: c::SetupConnectionError = decode(&mut answer.payload).unwrap();
                    assert_eq!(err.flags, 0);
                    assert_eq!(err.error_code.as_bytes(), code.as_bytes());
                };
                let (_, status) = tokio::join!(
                    client,
                    sv2::native(relay, registry.register("native", 0).unwrap(), &SECRET)
                );
                assert!(status.is_err());
            }
        })
        .await
        .unwrap();
    }
}
