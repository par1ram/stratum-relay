//! A V1 ASIC uses a dedicated SV2 extended channel. Keep the four-byte V1
//! extranonce stable; the pool's prefix and padding are committed in coinbase1.
use std::collections::{HashMap, VecDeque};

use anyhow::{Context, Result, bail, ensure};
use binary_sv2::{B032, Str0255, U256};
use common_messages_sv2 as common;
use mining_sv2 as m;
use serde_json::{Value, json};
use tokio::{sync::mpsc, time::timeout};

use super::{
    io_timeout,
    wire::{Wire, error, notification},
};
use crate::{
    config::Config,
    sv2::{CHANNEL, check_setup_success, decode, frame, upstream},
    sv2_transport::{Connection, Frame},
};

const EXTRA: usize = 4;
const ROLLING: u32 = 0x1fff_e000;
const REQUIRE_ROLLING: u32 = 4;

fn string(bytes: &[u8]) -> Result<Str0255<'_>> {
    Str0255::new(bytes).map_err(|_| anyhow::anyhow!("SV2 string exceeds 255 bytes"))
}

pub(super) async fn open(cfg: &std::sync::Arc<Config>, pool: usize, inlet: &str) -> Result<Wire> {
    let (host, port) = cfg.pools[pool]
        .address
        .rsplit_once(':')
        .context("invalid pool endpoint")?;
    let budget = io_timeout(cfg);
    let mut flags = REQUIRE_ROLLING;
    let connection = loop {
        let mut up = upstream(cfg, pool, inlet).await?;
        let setup = common::SetupConnection {
            protocol: common::Protocol::MiningProtocol,
            min_version: 2,
            max_version: 2,
            flags,
            endpoint_host: string(host.trim_matches(['[', ']']).as_bytes())?,
            endpoint_port: port.parse()?,
            vendor: string(b"stratum-relay")?,
            hardware_version: string(b"")?,
            firmware: string(env!("CARGO_PKG_VERSION").as_bytes())?,
            device_id: string(b"")?,
        };
        up.writer
            .send(&frame(common::MESSAGE_TYPE_SETUP_CONNECTION, 0, setup)?)
            .await?;
        let mut reply = timeout(budget, up.reader.read())
            .await
            .context("SV2 setup timed out")??;
        if flags != 0
            && reply.extension_type == 0
            && reply.msg_type == common::MESSAGE_TYPE_SETUP_CONNECTION_ERROR
        {
            let err: common::SetupConnectionError = decode(&mut reply.payload)?;
            if err.flags & REQUIRE_ROLLING != 0 {
                flags = 0;
                continue;
            }
        }
        let ack = check_setup_success(&mut reply)?;
        ensure!(
            flags == 0 || ack.flags & 1 == 0,
            "pool negotiated contradictory version flags"
        );
        break up;
    };
    let cap = cfg.max_pending;
    let (requests, rx) = mpsc::channel(cap);
    let (tx, replies) = mpsc::channel(cap);
    let adapter = Adapter::new(cap, cfg.max_line_bytes, flags != 0, cfg.sv2_nominal_hps);
    let task = tokio::spawn(async move {
        if let Err(error) = adapter.run(connection, rx, &tx).await {
            let _ = tx.send(Err(error.context("SV2 translation ended"))).await;
        }
    });
    Ok(Wire::translated(replies, requests, task, budget))
}

struct Job {
    id: u32,
    version: u32,
    prefix: String,
    suffix: String,
    branches: Vec<String>,
}

struct Channel {
    id: u32,
    group: Option<u32>,
    user: String,
    prefix: String,
    padding: usize,
    difficulty: f64,
}

impl Channel {
    fn matches(&self, id: u32) -> bool {
        self.id == id || self.group == Some(id)
    }
}

struct Prev {
    hash: String,
    bits: u32,
    time: u32,
}

/// Success can acknowledge multiple submits. Delay a batch response when an
/// individual error is still in flight; never guess which V1 ID succeeded.
#[derive(Default)]
struct Submits {
    next: u32,
    pending: VecDeque<(u32, Value)>,
    batches: VecDeque<(u32, usize)>,
}

impl Submits {
    fn reserve(&mut self, id: &Value, cap: usize) -> Result<u32> {
        ensure!(
            self.pending.len() < cap,
            "too many outstanding translated shares"
        );
        let seq = self.next;
        self.next = seq
            .checked_add(1)
            .context("SV2 sequence space exhausted; reconnect required")?;
        self.pending.push_back((seq, id.clone()));
        Ok(seq)
    }

    fn take(&mut self, sequence: u32) -> Result<Value> {
        let i = self
            .pending
            .iter()
            .position(|(n, _)| *n == sequence)
            .context("unmatched SV2 share response")?;
        Ok(self.pending.remove(i).expect("located pending share").1)
    }

    fn acknowledge(&mut self, last: u32, count: u32) -> Result<Vec<Value>> {
        ensure!(count > 0, "empty SV2 share acknowledgement");
        let mut replies = vec![ok(&self.take(last)?, json!(true))];
        if count > 1 {
            // The pool names exactly one successful submit. All other successes
            // belong to some as-yet-unresolved submits already on the wire.
            // A later rejection, or an out-of-order success, can disambiguate.
            let exclusive_end = self.next;
            let anonymous = (count - 1) as usize;
            if let Some((_, n)) = self
                .batches
                .back_mut()
                .filter(|(end, _)| *end == exclusive_end)
            {
                *n = n.checked_add(anonymous).context("invalid batch count")?;
            } else {
                self.batches.push_back((exclusive_end, anonymous));
            }
        }
        self.resolve(&mut replies)?;
        Ok(replies)
    }

    fn reject(&mut self, sequence: u32, reason: &str) -> Result<Vec<Value>> {
        let mut replies = vec![error(&self.take(sequence)?, 23, reason)];
        self.resolve(&mut replies)?;
        Ok(replies)
    }

    fn resolve(&mut self, replies: &mut Vec<Value>) -> Result<()> {
        let mut candidates = self.pending.iter().peekable();
        let mut eligible = 0;
        let mut successes = 0usize;
        let mut resolved = (0, 0);
        for (index, &(end, count)) in self.batches.iter().enumerate() {
            while candidates.next_if(|(seq, _)| *seq < end).is_some() {
                eligible += 1;
            }
            successes = successes
                .checked_add(count)
                .context("invalid batch count")?;
            ensure!(
                successes <= eligible,
                "pool acknowledged more shares than submitted"
            );
            if successes == eligible {
                resolved = (index + 1, eligible);
            }
        }
        self.batches.drain(..resolved.0);
        for (_, id) in self.pending.drain(..resolved.1) {
            replies.push(ok(&id, json!(true)));
        }
        Ok(())
    }
}

struct Adapter {
    cap: usize,
    max_line: usize,
    rolling: bool,
    mask: u32,
    nominal: f32,
    next_request: u32,
    opening: Option<(u32, Value, String)>,
    channel: Option<Channel>,
    prev: Option<Prev>,
    future: HashMap<u32, Job>,
    issued: VecDeque<(u32, u32)>,
    submits: Submits,
}

fn ok(id: &Value, result: Value) -> Value {
    json!({"id":id, "result":result, "error":null})
}
fn word(v: &Value) -> Option<u32> {
    let s = v.as_str()?;
    (s.len() == 8 && s.is_ascii())
        .then(|| u32::from_str_radix(s, 16).ok())
        .flatten()
}
fn difficulty(target: &[u8]) -> Result<f64> {
    let n = target
        .iter()
        .rev()
        .fold(0.0, |acc, &b| acc * 256.0 + f64::from(b));
    ensure!(n > 0.0, "zero SV2 mining target");
    Ok(65535.0 * 2f64.powi(208) / n)
}

impl Adapter {
    fn new(cap: usize, max_line: usize, rolling: bool, nominal: f32) -> Self {
        Self {
            cap,
            max_line,
            rolling,
            nominal,
            mask: 0,
            next_request: 0,
            opening: None,
            channel: None,
            prev: None,
            future: HashMap::new(),
            issued: VecDeque::new(),
            submits: Submits::default(),
        }
    }

    async fn run(
        mut self,
        mut up: Connection,
        mut rx: mpsc::Receiver<Value>,
        tx: &mpsc::Sender<Result<Value>>,
    ) -> Result<()> {
        loop {
            let replies = tokio::select! {
                input = rx.recv() => {
                    let Some(msg) = input else { return Ok(()) };
                    self.request(&msg, &mut up).await?
                }
                input = up.reader.read() => self.pool(input?)?,
            };
            for msg in replies {
                tx.send(Ok(msg)).await.context("miner session ended")?;
            }
        }
    }

    async fn request(&mut self, req: &Value, up: &mut Connection) -> Result<Vec<Value>> {
        let id = &req["id"];
        let p = &req["params"];
        let reply = match req["method"].as_str() {
            Some("mining.subscribe") => ok(
                id,
                json!([
                    [["mining.set_difficulty", "1"], ["mining.notify", "1"]],
                    "",
                    EXTRA
                ]),
            ),
            Some("mining.extranonce.subscribe") => ok(id, json!(true)),
            Some("mining.configure") => {
                let mut options = serde_json::Map::new();
                for code in p[0]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                {
                    let accepted = match code {
                        "subscribe-extranonce" => true,
                        "version-rolling" if self.rolling => {
                            let mask = if p[1]["version-rolling.mask"].is_null() {
                                ROLLING
                            } else {
                                word(&p[1]["version-rolling.mask"]).unwrap_or(0) & ROLLING
                            };
                            let min = p[1]["version-rolling.min-bit-count"].as_u64().unwrap_or(0);
                            if mask != 0 && u64::from(mask.count_ones()) >= min {
                                self.mask = mask;
                                options.insert(
                                    "version-rolling.mask".into(),
                                    json!(format!("{mask:08x}")),
                                );
                                true
                            } else {
                                false
                            }
                        }
                        _ => false,
                    };
                    options.insert(code.to_owned(), json!(accepted));
                }
                ok(id, Value::Object(options))
            }
            Some("mining.authorize") => {
                let user = p[0].as_str().unwrap_or("");
                if let Some(ch) = &self.channel {
                    ok(id, json!(user == ch.user))
                } else if user.is_empty() || user.len() > 255 || self.opening.is_some() {
                    error(
                        id,
                        24,
                        "expected one worker identity per SV2 extended channel",
                    )
                } else {
                    let request_id = self.next_request;
                    self.next_request = request_id
                        .checked_add(1)
                        .context("channel request ID exhausted")?;
                    let open = m::OpenExtendedMiningChannel {
                        request_id,
                        user_identity: string(user.as_bytes())?,
                        nominal_hash_rate: self.nominal,
                        max_target: U256::new(&[255; 32]).expect("32-byte target"),
                        min_extranonce_size: EXTRA as u16,
                    };
                    up.writer
                        .send(&frame(
                            m::MESSAGE_TYPE_OPEN_EXTENDED_MINING_CHANNEL,
                            0,
                            open,
                        )?)
                        .await?;
                    self.opening = Some((request_id, id.clone(), user.into()));
                    return Ok(vec![]);
                }
            }
            Some("mining.submit") => match self.submit(p, id)? {
                Ok(submit) => {
                    up.writer.send(&submit).await?;
                    return Ok(vec![]);
                }
                Err(reason) => error(id, 20, reason),
            },
            _ => error(id, 20, "unsupported method on translated SV2 channel"),
        };
        Ok(vec![reply])
    }

    fn submit(
        &mut self,
        p: &Value,
        id: &Value,
    ) -> Result<std::result::Result<Frame, &'static str>> {
        let Some(ch) = &self.channel else {
            return Ok(Err("worker is not authorized"));
        };
        if p[0].as_str() != Some(ch.user.as_str()) {
            return Ok(Err("unauthorized worker"));
        }
        let Some((job_id, version)) = p[1]
            .as_str()
            .and_then(|s| s.parse::<u32>().ok())
            .and_then(|job| self.issued.iter().copied().find(|&(j, _)| j == job))
        else {
            return Ok(Err("stale job"));
        };
        let Some((ntime, nonce)) = word(&p[3]).zip(word(&p[4])) else {
            return Ok(Err("invalid ntime or nonce"));
        };
        let mut extranonce = vec![0; ch.padding];
        let Some(extra) = p[2]
            .as_str()
            .filter(|s| s.len() == 2 * EXTRA)
            .and_then(|s| hex::decode(s).ok())
        else {
            return Ok(Err("invalid extranonce2"));
        };
        extranonce.extend(extra);
        let version = if p[5].is_null() {
            version
        } else {
            let Some(bits) = word(&p[5]).filter(|bits| self.mask != 0 && bits & !self.mask == 0)
            else {
                return Ok(Err("invalid version bits"));
            };
            (version & !self.mask) | bits
        };
        let sequence_number = self.submits.reserve(id, self.cap)?;
        let msg = m::SubmitSharesExtended {
            channel_id: ch.id,
            job_id,
            version,
            nonce,
            ntime,
            sequence_number,
            extranonce: B032::new(&extranonce).expect("negotiated width is bounded"),
        };
        Ok(Ok(frame(
            m::MESSAGE_TYPE_SUBMIT_SHARES_EXTENDED,
            CHANNEL,
            msg,
        )?))
    }

    fn pool(&mut self, mut msg: Frame) -> Result<Vec<Value>> {
        if msg.extension_type & !CHANNEL != 0 {
            return Ok(vec![]);
        }
        let payload = &mut msg.payload;
        match (msg.extension_type, msg.msg_type) {
            (0, common::MESSAGE_TYPE_RECONNECT) => bail!("pool requested reconnect"),
            (0, m::MESSAGE_TYPE_OPEN_MINING_CHANNEL_ERROR) => {
                let a: m::OpenMiningChannelError = decode(payload)?;
                let (request, id, _) = self.opening.take().context("unexpected channel error")?;
                ensure!(request == a.request_id, "wrong channel request ID");
                return Ok(vec![error(
                    &id,
                    24,
                    &String::from_utf8_lossy(a.error_code.as_bytes()),
                )]);
            }
            (0, m::MESSAGE_TYPE_OPEN_EXTENDED_MINING_CHANNEL_SUCCESS) => {
                let a: m::OpenExtendedMiningChannelSuccess = decode(payload)?;
                let (request, id, user) =
                    self.opening.take().context("unexpected channel response")?;
                ensure!(
                    request == a.request_id
                        && (EXTRA..=32).contains(&usize::from(a.extranonce_size)),
                    "invalid extended channel allocation"
                );
                self.channel = Some(Channel {
                    id: a.channel_id,
                    group: Some(a.group_channel_id),
                    user,
                    prefix: a.extranonce_prefix.hex_string(),
                    padding: usize::from(a.extranonce_size) - EXTRA,
                    difficulty: difficulty(a.target.as_bytes())?,
                });
                return Ok(vec![ok(&id, json!(true))]);
            }
            _ => {}
        }
        let Some(ch) = self.channel.as_mut() else {
            return Ok(vec![]);
        };
        if msg.extension_type == CHANNEL {
            let id = payload.get(..4).context("missing channel ID")?;
            if !ch.matches(u32::from_le_bytes(id.try_into()?)) {
                return Ok(vec![]);
            }
        }
        match (msg.extension_type, msg.msg_type) {
            (0, m::MESSAGE_TYPE_SET_GROUP_CHANNEL) => {
                let group: m::SetGroupChannel = decode(payload)?;
                if group.channel_ids.as_slice().contains(&ch.id) {
                    ch.group = Some(group.group_channel_id)
                }
            }
            (CHANNEL, m::MESSAGE_TYPE_CLOSE_CHANNEL) => bail!("extended channel closed by pool"),
            (CHANNEL, m::MESSAGE_TYPE_SET_TARGET) => {
                let target: m::SetTarget = decode(payload)?;
                ch.difficulty = difficulty(target.target.as_bytes())?;
            }
            (CHANNEL, m::MESSAGE_TYPE_SET_EXTRANONCE_PREFIX) => {
                let set: m::SetExtranoncePrefix = decode(payload)?;
                if set.channel_id == ch.id {
                    ch.prefix = set.extranonce_prefix.hex_string();
                }
            }
            (CHANNEL, m::MESSAGE_TYPE_NEW_EXTENDED_MINING_JOB) => {
                let j: m::NewExtendedMiningJob = decode(payload)?;
                // Future jobs are retained until a prevhash arrives. Reject
                // templates too large for the V1 inlet before hex expansion.
                let hex_bytes = 2
                    * (j.coinbase_tx_prefix.len()
                        + j.coinbase_tx_suffix.len()
                        + 32 * j.merkle_path.as_slice().len()
                        + ch.padding)
                    + ch.prefix.len();
                ensure!(
                    hex_bytes <= self.max_line,
                    "job exceeds downstream V1 frame limit"
                );
                ensure!(
                    !self.rolling || j.version_rolling_allowed,
                    "fixed version despite negotiated version rolling"
                );
                let job = Job {
                    id: j.job_id,
                    version: j.version,
                    prefix: format!(
                        "{}{}{}",
                        j.coinbase_tx_prefix.hex_string(),
                        ch.prefix,
                        "00".repeat(ch.padding)
                    ),
                    suffix: j.coinbase_tx_suffix.hex_string(),
                    branches: j
                        .merkle_path
                        .as_slice()
                        .iter()
                        .map(U256::hex_string)
                        .collect(),
                };
                if let Some(t) = j.ntime_start.into_inner() {
                    return self.publish(job, t, false);
                }
                ensure!(
                    self.future.len() < self.cap || self.future.contains_key(&job.id),
                    "future job limit exceeded"
                );
                self.future.insert(job.id, job);
            }
            (CHANNEL, m::MESSAGE_TYPE_MINING_SET_NEW_PREV_HASH) => {
                let prev: m::SetNewPrevHash = decode(payload)?;
                let job = self
                    .future
                    .remove(&prev.job_id)
                    .context("prevhash refers to unknown future job")?;
                let mut hash = prev.prev_hash.as_bytes().to_vec();
                for word in hash.as_chunks_mut::<4>().0 {
                    word.reverse();
                }
                self.prev = Some(Prev {
                    hash: hex::encode(hash),
                    bits: prev.nbits,
                    time: prev.ntime_start,
                });
                self.future.clear();
                self.issued.clear();
                return self.publish(job, prev.ntime_start, true);
            }
            (CHANNEL, m::MESSAGE_TYPE_SUBMIT_SHARES_SUCCESS) => {
                let ack: m::SubmitSharesSuccess = decode(payload)?;
                ensure!(
                    ack.channel_id == ch.id,
                    "share ACK belongs to a different channel"
                );
                return self
                    .submits
                    .acknowledge(ack.last_sequence_number, ack.new_submits_accepted_count);
            }
            (CHANNEL, m::MESSAGE_TYPE_SUBMIT_SHARES_ERROR) => {
                let e: m::SubmitSharesError = decode(payload)?;
                ensure!(
                    e.channel_id == ch.id,
                    "share error belongs to a different channel"
                );
                return self.submits.reject(
                    e.sequence_number,
                    &String::from_utf8_lossy(e.error_code.as_bytes()),
                );
            }
            _ => {}
        }
        Ok(vec![])
    }

    fn publish(&mut self, job: Job, time: u32, clean: bool) -> Result<Vec<Value>> {
        let prev = self.prev.as_ref().context("active job before prevhash")?;
        ensure!(time >= prev.time, "job time precedes current prevhash");
        self.issued.retain(|(id, _)| *id != job.id);
        if self.issued.len() >= self.cap {
            self.issued.pop_front();
        }
        self.issued.push_back((job.id, job.version));
        let diff = self.channel.as_ref().context("missing channel")?.difficulty;
        Ok(vec![
            notification("mining.set_difficulty", json!([diff])),
            notification(
                "mining.notify",
                json!([
                    job.id.to_string(),
                    prev.hash,
                    job.prefix,
                    job.suffix,
                    job.branches,
                    format!("{:08x}", job.version),
                    format!("{:08x}", prev.bits),
                    format!("{time:08x}"),
                    clean
                ]),
            ),
        ])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ambiguous_ack_never_confirms_the_wrong_rpc_id() {
        let mut submitted = Submits::default();
        for n in 0..4 {
            submitted.reserve(&json!(100 + n), 8).unwrap();
        }
        // The second share was most recently validated; the pool also
        // accepted another, unnamed share. Either side of index 1 is possible.
        assert_eq!(
            submitted.acknowledge(1, 2).unwrap(),
            [ok(&json!(101), json!(true))]
        );
        submitted.reserve(&json!(104), 8).unwrap();
        assert_eq!(
            submitted.acknowledge(0, 1).unwrap(),
            [ok(&json!(100), json!(true))]
        );
        assert_eq!(
            submitted.reject(2, "bad").unwrap(),
            [error(&json!(102), 23, "bad"), ok(&json!(103), json!(true))]
        );
        assert_eq!(submitted.pending.front().unwrap().1, json!(104));
    }
}
