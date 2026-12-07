//! Per-connection Stratum V1 state. Socket ownership stays with the session task.
use std::collections::{HashMap, VecDeque};
use std::fmt;

use anyhow::{Context, Result, bail, ensure};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio::{
    net::TcpStream,
    time::{Duration, timeout},
};
use tokio_util::codec::{FramedRead, FramedWrite, LinesCodec};
use tokio_util::task::AbortOnDropHandle;

pub(super) struct Wire {
    pub reader: WireReader,
    pub writer: WireWriter,
    _adapter: Option<AbortOnDropHandle<()>>,
}

enum Incoming {
    Tcp(FramedRead<tokio::net::tcp::OwnedReadHalf, LinesCodec>),
    Translated(mpsc::Receiver<Result<Value>>),
}
enum Outgoing {
    Tcp(FramedWrite<tokio::net::tcp::OwnedWriteHalf, LinesCodec>),
    Translated(mpsc::Sender<Value>),
}

pub(super) struct WireReader {
    frames: Incoming,
    early: VecDeque<Value>,
}

pub(super) struct WireWriter {
    pub(super) permit: Option<crate::admission::Route>,
    frames: Outgoing,
    write_timeout: Duration,
    max_line: usize,
}

impl WireReader {
    async fn frame(&mut self) -> Result<Value> {
        let line = match &mut self.frames {
            Incoming::Tcp(frames) => frames.next().await.context("connection closed")??,
            Incoming::Translated(rx) => return rx.recv().await.context("SV2 adapter closed")?,
        };
        let msg: Value = serde_json::from_str(&line).context("invalid JSON frame")?;
        ensure!(msg.is_object(), "expected a JSON-RPC object");
        Ok(msg)
    }

    /// Keep reading during an outage so a client FIN also cancels pool recovery.
    /// The active loop consumes these frames in order after the new route opens.
    pub async fn monitor_recovery(&mut self, cap: usize) -> Result<()> {
        loop {
            let frame = self.frame().await?;
            ensure!(
                self.early.len() < cap,
                "too many requests during pool recovery"
            );
            self.early.push_back(frame);
        }
    }

    pub async fn read(&mut self) -> Result<Value> {
        if let Some(frame) = self.early.pop_front() {
            return Ok(frame);
        }
        self.frame().await
    }
}

impl WireWriter {
    pub async fn send(&mut self, msg: &Value) -> Result<()> {
        self.send_on_write(msg, || {}).await
    }

    pub async fn send_on_write(&mut self, msg: &Value, on_write: impl FnOnce()) -> Result<()> {
        match &mut self.frames {
            Outgoing::Translated(tx) => {
                let slot = timeout(self.write_timeout, tx.reserve())
                    .await
                    .context("adapter write timed out")??;
                on_write();
                slot.send(msg.clone());
            }
            Outgoing::Tcp(frames) => {
                let line = serde_json::to_string(msg)?;
                ensure!(line.len() <= self.max_line, "encoded frame too long");
                if let Some(permit) = &self.permit {
                    permit.charge(line.len() + 1).await?;
                }
                on_write();
                timeout(self.write_timeout, frames.send(line))
                    .await
                    .context("write timed out")??;
            }
        }
        Ok(())
    }
}

impl Wire {
    pub fn new(socket: TcpStream, max_line: usize, write_timeout: Duration) -> Result<Self> {
        socket.set_nodelay(true)?;
        let (reader, writer) = socket.into_split();
        Ok(Self {
            reader: WireReader {
                frames: Incoming::Tcp(FramedRead::new(
                    reader,
                    LinesCodec::new_with_max_length(max_line),
                )),
                early: VecDeque::new(),
            },
            writer: WireWriter {
                permit: None,
                frames: Outgoing::Tcp(FramedWrite::new(writer, LinesCodec::new())),
                write_timeout,
                max_line,
            },
            _adapter: None,
        })
    }

    pub fn translated(
        rx: mpsc::Receiver<Result<Value>>,
        tx: mpsc::Sender<Value>,
        task: tokio::task::JoinHandle<()>,
        write_timeout: Duration,
    ) -> Self {
        Self {
            reader: WireReader {
                frames: Incoming::Translated(rx),
                early: VecDeque::new(),
            },
            writer: WireWriter {
                permit: None,
                frames: Outgoing::Translated(tx),
                write_timeout,
                max_line: 0,
            },
            _adapter: Some(AbortOnDropHandle::new(task)),
        }
    }

    pub async fn read(&mut self) -> Result<Value> {
        self.reader.read().await
    }
    pub async fn send(&mut self, msg: &Value) -> Result<()> {
        self.writer.send(msg).await
    }
}

pub(super) fn error(id: &Value, code: i32, reason: &str) -> Value {
    json!({"id": id, "result": null, "error": [code, reason, null]})
}

pub(super) fn notification(method: &str, params: Value) -> Value {
    json!({"id": null, "method": method, "params": params})
}

pub(super) fn rpc_ok(msg: &Value) -> bool {
    msg["error"].is_null() && !msg["result"].is_null() && msg["result"] != false
}

/// The destination speaks Stratum, but cannot take over this miner's state.
/// Authentication policy and extranonce widths are session-specific.
#[derive(Debug)]
pub(super) struct Incompatible(pub &'static str);
impl fmt::Display for Incompatible {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for Incompatible {}

#[derive(Clone, Default)]
pub(super) struct Handshake {
    pub configure: Option<(Value, Value)>,
    pub subscribe: Option<Value>,
    pub workers: Vec<Value>,
    pub miner_width: Option<usize>,
    pub resizable: bool,
    pub revision: u64,
}

impl Handshake {
    pub fn confirm_replayed_config(&mut self, next: Value) -> Result<Option<Value>> {
        let (request, previous) = self
            .configure
            .as_mut()
            .context("missing initial configuration")?;
        let mut expected = previous.clone();
        let notice = if next["version-rolling"] == true {
            let mask = &next["version-rolling.mask"];
            validate_mask(request, mask)?;
            expected["version-rolling.mask"] = mask.clone();
            Some(notification("mining.set_version_mask", json!([mask])))
        } else {
            None
        };
        if next != expected {
            return Err(Incompatible("pool configuration differs").into());
        }
        *previous = next;
        Ok(notice)
    }

    pub fn can_record(&self, request: &Value, cap: usize) -> bool {
        match request["method"].as_str() {
            Some("mining.subscribe") => self.subscribe.is_none(),
            Some("mining.configure") => {
                let params = &request["params"];
                if !params.as_array().is_some_and(|p| {
                    p.len() == 2
                        && p[1].is_object()
                        && p[0]
                            .as_array()
                            .is_some_and(|codes| codes.iter().all(Value::is_string))
                }) {
                    return false;
                }
                let extensions = &params[0];
                if extensions
                    .as_array()
                    .is_some_and(|codes| codes.iter().any(|c| c == "minimum-difficulty"))
                    && !request["params"][1]["minimum-difficulty.value"]
                        .as_f64()
                        .is_some_and(|v| v.is_finite() && v >= 0.0)
                {
                    return false;
                }
                (self.configure.is_none() && self.subscribe.is_none()) || minimum_only(request)
            }
            Some("mining.authorize") => {
                request["params"][0].is_string()
                    && (self.workers.len() < cap
                        || self
                            .workers
                            .iter()
                            .any(|w| w["params"][0] == request["params"][0]))
            }
            _ => true,
        }
    }

    pub fn record(&mut self, request: Value, response: &mut Value, route: &mut Work) -> Result<()> {
        if !rpc_ok(response) {
            return Ok(());
        }
        match request["method"].as_str() {
            Some("mining.configure") => {
                ensure!(
                    response["result"].is_object(),
                    "invalid configuration response"
                );
                if response["result"]["version-rolling"] == true {
                    validate_mask(&request, &response["result"]["version-rolling.mask"])?;
                }
                self.resizable |= response["result"]["subscribe-extranonce"] == true;
                if let Some((original, agreed)) = &mut self.configure {
                    ensure!(minimum_only(&request), "unsupported reconfiguration");
                    if response["result"]["minimum-difficulty"] != true {
                        return Ok(());
                    }
                    let extensions = original["params"][0]
                        .as_array_mut()
                        .context("missing extension list")?;
                    if !extensions.iter().any(|c| c == "minimum-difficulty") {
                        extensions.push(json!("minimum-difficulty"));
                    }
                    original["params"][1]["minimum-difficulty.value"] =
                        request["params"][1]["minimum-difficulty.value"].clone();
                    agreed["minimum-difficulty"] = json!(true);
                } else {
                    self.configure = Some((request, response["result"].clone()));
                }
            }
            Some("mining.subscribe") => {
                let nonce = Nonce::from_subscription(&response["result"])?;
                self.miner_width = Some(nonce.width);
                route.nonce = Some(nonce);
                // The pool's prefix is carried in coinbase1 on every job.
                response["result"][1] = json!("");
                self.subscribe = Some(request);
            }
            Some("mining.authorize") => {
                ensure!(response["result"] == true, "invalid authorization result");
                self.workers
                    .retain(|w| w["params"][0] != request["params"][0]);
                self.workers.push(request);
            }
            _ => return Ok(()),
        }
        self.revision += 1;
        Ok(())
    }
}

fn minimum_only(request: &Value) -> bool {
    request["params"][0]
        .as_array()
        .is_some_and(|codes| codes.len() == 1 && codes[0] == "minimum-difficulty")
}

fn validate_mask(request: &Value, mask: &Value) -> Result<()> {
    fn bits(raw: &Value) -> Result<u32> {
        let hex = raw
            .as_str()
            .filter(|s| s.len() == 8 && s.bytes().all(|b| b.is_ascii_hexdigit()))
            .context("invalid version rolling mask")?;
        Ok(u32::from_str_radix(hex, 16)?)
    }
    let advertised = &request["params"][1]["version-rolling.mask"];
    let allowed = if advertised.is_null() {
        u32::MAX
    } else {
        bits(advertised)?
    };
    ensure!(
        bits(mask)? & !allowed == 0,
        "pool expanded miner version rolling mask"
    );
    Ok(())
}

#[derive(Clone)]
pub(super) struct Nonce {
    prefix: String,
    width: usize,
}

fn is_hex(s: &str) -> bool {
    s.len().is_multiple_of(2) && s.bytes().all(|b| b.is_ascii_hexdigit())
}

fn fixed_hex(value: &Value, bytes: usize) -> bool {
    value
        .as_str()
        .is_some_and(|s| s.len() == bytes * 2 && is_hex(s))
}

impl Nonce {
    fn parse(prefix: &Value, width: &Value) -> Result<Self> {
        let prefix = prefix.as_str().context("missing pool extranonce1")?;
        ensure!(is_hex(prefix), "invalid pool extranonce1");
        // A Bitcoin coinbase scriptSig is at most 100 bytes.
        let width = width
            .as_u64()
            .filter(|n| (1..=100).contains(n))
            .context("invalid pool extranonce2 size")? as usize;
        ensure!(
            prefix.len() / 2 + width <= 100,
            "oversized coinbase extranonce"
        );
        Ok(Self {
            prefix: prefix.to_owned(),
            width,
        })
    }

    pub fn from_subscription(result: &Value) -> Result<Self> {
        ensure!(result[0].is_array(), "invalid subscription result");
        Self::parse(&result[1], &result[2])
    }
}

pub(super) fn job_fields(params: &[Value]) -> Result<(&str, &str, bool)> {
    ensure!(params.len() >= 9, "incomplete job notification");
    let upstream_id = params[0].as_str().context("invalid upstream job id")?;
    let coinbase1 = params[2]
        .as_str()
        .filter(|s| !s.is_empty() && is_hex(s))
        .context("invalid coinbase1")?;
    ensure!(fixed_hex(&params[1], 32), "invalid previous block hash");
    ensure!(
        params[3]
            .as_str()
            .is_some_and(|s| !s.is_empty() && is_hex(s)),
        "invalid coinbase2"
    );
    let branches = params[4].as_array().context("invalid merkle branch list")?;
    ensure!(
        branches.iter().all(|hash| fixed_hex(hash, 32)),
        "invalid merkle branch hash"
    );
    ensure!(fixed_hex(&params[5], 4), "invalid block version");
    ensure!(fixed_hex(&params[6], 4), "invalid block difficulty bits");
    ensure!(fixed_hex(&params[7], 4), "invalid block time");
    let clean = params[8].as_bool().context("invalid clean_jobs flag")?;
    Ok((upstream_id, coinbase1, clean))
}

/// Captures how to reverse a specific job, even after a later difficulty change.
struct Job {
    upstream_id: String,
    miner_width: usize,
    padding: String,
    difficulty: f64,
}

pub(super) struct Work {
    pub nonce: Option<Nonce>,
    next_difficulty: f64,
    jobs: HashMap<String, Job>,
    order: VecDeque<String>,
    next_job: u64,
    force_clean: bool,
}

impl Default for Work {
    fn default() -> Self {
        Self {
            nonce: None,
            next_difficulty: 1.0,
            jobs: HashMap::new(),
            order: VecDeque::new(),
            next_job: 0,
            force_clean: true,
        }
    }
}

impl Work {
    pub fn has_job(&self) -> bool {
        !self.jobs.is_empty()
    }

    pub fn install_nonce(&mut self, hs: &mut Handshake, nonce: Nonce) -> Result<Option<Value>> {
        let width = hs.miner_width.context("extranonce before subscribe")?;
        let mut notice = None;
        if nonce.width < width {
            if !hs.resizable {
                return Err(Incompatible("smaller extranonce2 requires resubscription").into());
            }
            hs.miner_width = Some(nonce.width);
            hs.revision += 1;
            notice = Some(notification(
                "mining.set_extranonce",
                json!(["", nonce.width]),
            ));
        }
        self.nonce = Some(nonce);
        self.force_clean = true;
        Ok(notice)
    }

    pub fn translate_notification(
        &mut self,
        hs: &mut Handshake,
        mut msg: Value,
        epoch: u128,
        cap: usize,
    ) -> Result<Option<Value>> {
        match msg["method"].as_str() {
            Some("mining.set_difficulty") => {
                self.next_difficulty = msg["params"][0]
                    .as_f64()
                    .filter(|d| d.is_finite() && *d > 0.0 && (*d * 4_294_967_296.0).is_finite())
                    .context("invalid share difficulty")?;
            }
            Some("mining.set_version_mask") => {
                let (request, agreed) =
                    hs.configure.as_mut().context("unsolicited version mask")?;
                ensure!(
                    agreed["version-rolling"] == true,
                    "version rolling not negotiated"
                );
                let mask = &msg["params"][0];
                validate_mask(request, mask)?;
                agreed["version-rolling.mask"] = mask.clone();
            }
            Some("mining.set_extranonce") => {
                let nonce = Nonce::parse(&msg["params"][0], &msg["params"][1])?;
                return self.install_nonce(hs, nonce);
            }
            Some("mining.notify") => {
                let params = msg["params"]
                    .as_array_mut()
                    .context("invalid notify params")?;
                let (upstream_id, coinbase1, clean) = job_fields(params)?;
                let upstream_id = upstream_id.to_owned();
                let nonce = self.nonce.as_ref().context("job before subscription")?;
                let width = hs
                    .miner_width
                    .context("missing downstream extranonce size")?;
                let padding = "00".repeat(
                    nonce
                        .width
                        .checked_sub(width)
                        .context("incompatible extranonce2")?,
                );
                params[2] = json!(format!("{coinbase1}{}{padding}", nonce.prefix));
                if clean || self.force_clean {
                    self.jobs.clear();
                    self.order.clear();
                    params[8] = json!(true);
                    self.force_clean = false;
                } else {
                    // A reused pool id now denotes a different template.
                    self.jobs.retain(|_, job| job.upstream_id != upstream_id);
                    self.order.retain(|id| self.jobs.contains_key(id));
                }
                if self.order.len() >= cap
                    && let Some(old) = self.order.pop_front()
                {
                    self.jobs.remove(&old);
                }
                self.next_job = self
                    .next_job
                    .checked_add(1)
                    .context("job counter exhausted")?;
                let id = format!("{epoch:x}-{:x}", self.next_job);
                self.jobs.insert(
                    id.clone(),
                    Job {
                        upstream_id,
                        miner_width: width,
                        padding,
                        difficulty: self.next_difficulty,
                    },
                );
                self.order.push_back(id.clone());
                params[0] = json!(id);
            }
            Some("client.reconnect") => bail!("upstream requested reconnect"),
            Some(_) => {}
            None => bail!("invalid notification"),
        }
        Ok(Some(msg))
    }

    pub fn submit(&self, msg: &mut Value) -> std::result::Result<f64, (i32, &'static str)> {
        let params = msg["params"]
            .as_array_mut()
            .ok_or((20, "invalid share parameters"))?;
        if params.len() < 5 {
            return Err((20, "incomplete share"));
        }
        let job = params[1]
            .as_str()
            .and_then(|id| self.jobs.get(id))
            .ok_or((21, "stale or unknown job"))?;
        let miner_nonce = params[2]
            .as_str()
            .filter(|s| s.len() == 2 * job.miner_width && is_hex(s))
            .ok_or((20, "incorrect extranonce2"))?;
        params[2] = json!(format!("{}{miner_nonce}", job.padding));
        params[1] = json!(job.upstream_id);
        Ok(job.difficulty)
    }

    pub fn transactions(&self, msg: &mut Value) -> bool {
        let Some(job) = msg["params"][0].as_str().and_then(|id| self.jobs.get(id)) else {
            return false;
        };
        msg["params"][0] = json!(job.upstream_id);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn subscription(prefix: &str, width: usize) -> (Work, Handshake) {
        let mut work = Work::default();
        let mut hs = Handshake::default();
        let req = json!({"method":"mining.subscribe","id":9,"params":["proxy"]});
        let mut rsp = json!({"id":9,"result":[[["mining.notify","s"]],prefix,width],"error":null});
        hs.record(req, &mut rsp, &mut work).unwrap();
        assert_eq!(rsp["result"][1], "");
        (work, hs)
    }

    fn job(id: &str, clean: bool) -> Value {
        notification(
            "mining.notify",
            json!([
                id,
                "11".repeat(32),
                "abcd",
                "1122",
                ["6A".repeat(32)],
                "20000000",
                "1701ffff",
                "6789abcd",
                clean
            ]),
        )
    }

    fn share(id: &Value, nonce: &str) -> Value {
        json!({"id":7,"method":"mining.submit","params":["u",id,nonce,"12345678","00000001","00100000"]})
    }

    fn announce(work: &mut Work, hs: &mut Handshake, job: Value) -> Value {
        work.translate_notification(hs, job, 100, 8)
            .unwrap()
            .unwrap()
    }

    #[test]
    fn coinbase_is_identical_at_both_ends_after_nonce_change_and_padding() {
        let (mut work, mut hs) = subscription("beef", 2);
        let first = announce(&mut work, &mut hs, job("a", false));
        assert_eq!(first["params"][2], "abcdbeef");
        let change = notification("mining.set_extranonce", json!(["cafe", 4]));
        assert!(
            work.translate_notification(&mut hs, change, 100, 8)
                .unwrap()
                .is_none()
        );
        let next = announce(&mut work, &mut hs, job("b", false));
        assert_eq!(next["params"][8], true);
        let mut submit = share(&next["params"][0], "5a6b");
        assert_eq!(work.submit(&mut submit).unwrap(), 1.0);
        let downstream = format!("{}5a6b1122", next["params"][2].as_str().unwrap());
        let upstream = format!("abcdcafe{}1122", submit["params"][2].as_str().unwrap());
        assert_eq!(downstream, "abcdcafe00005a6b1122");
        assert_eq!(upstream, downstream);
        assert_eq!(submit["params"][1], "b");
        assert_eq!(submit["params"][5], "00100000");
        assert_eq!(
            work.submit(&mut share(&first["params"][0], "1234"))
                .unwrap_err()
                .0,
            21
        );
    }

    #[test]
    fn shrinking_nonce_requires_miner_capability() {
        let (mut work, mut hs) = subscription("aa", 4);
        let change = notification("mining.set_extranonce", json!(["bb", 2]));
        assert!(
            work.translate_notification(&mut hs, change.clone(), 2, 8)
                .unwrap_err()
                .is::<Incompatible>()
        );
        assert_eq!(hs.miner_width, Some(4));
        hs.resizable = true;
        let update = work
            .translate_notification(&mut hs, change, 2, 8)
            .unwrap()
            .unwrap();
        assert_eq!(update["params"], json!(["", 2]));
        let next = announce(&mut work, &mut hs, job("same", false));
        assert_eq!(
            work.submit(&mut share(&next["params"][0], "00112233"))
                .unwrap_err()
                .0,
            20
        );
        assert!(work.submit(&mut share(&next["params"][0], "abcd")).is_ok());
    }

    #[test]
    fn difficulty_belongs_to_the_job_and_reused_ids_invalidate_the_old_template() {
        let (mut work, mut hs) = subscription("cc", 1);
        let first = announce(&mut work, &mut hs, job("1", false));
        announce(
            &mut work,
            &mut hs,
            notification("mining.set_difficulty", json!([8.25])),
        );
        let second = announce(&mut work, &mut hs, job("2", false));
        assert_eq!(
            work.submit(&mut share(&first["params"][0], "00")).unwrap(),
            1.0
        );
        assert_eq!(
            work.submit(&mut share(&second["params"][0], "00")).unwrap(),
            8.25
        );
        let reused = announce(&mut work, &mut hs, job("1", false));
        assert_ne!(first["params"][0], reused["params"][0]);
        assert_eq!(
            work.submit(&mut share(&first["params"][0], "00"))
                .unwrap_err()
                .0,
            21
        );
        assert!(work.submit(&mut share(&second["params"][0], "00")).is_ok());
    }

    #[test]
    fn repeat_minimum_difficulty_preserves_other_extensions_and_last_accepted_value() {
        let mut hs = Handshake::default();
        let mut work = Work::default();
        let setup = json!({"method":"mining.configure","params":[["version-rolling","subscribe-extranonce"],{"version-rolling.mask":"0000f000"}]});
        hs.record(setup, &mut json!({"result":{"version-rolling":true,"version-rolling.mask":"00003000","subscribe-extranonce":true}}), &mut work).unwrap();
        hs.record(
            json!({"method":"mining.subscribe","params":[]}),
            &mut json!({"result":[[],"ab",4]}),
            &mut work,
        )
        .unwrap();
        let minimum = |value| json!({"method":"mining.configure","params":[["minimum-difficulty"],{"minimum-difficulty.value":value}]});
        assert!(hs.can_record(&minimum(4096), 8));
        assert!(!hs.can_record(&minimum(-1), 8));
        let before = hs.revision;
        hs.record(
            minimum(4096),
            &mut json!({"result":{"minimum-difficulty":true}}),
            &mut work,
        )
        .unwrap();
        assert_eq!(hs.revision, before + 1);
        hs.record(
            minimum(512),
            &mut json!({"result":{"minimum-difficulty":false}}),
            &mut work,
        )
        .unwrap();
        assert_eq!(hs.revision, before + 1);
        let (req, reply) = hs.configure.unwrap();
        assert_eq!(
            req["params"],
            json!([["version-rolling","subscribe-extranonce","minimum-difficulty"],{"version-rolling.mask":"0000f000","minimum-difficulty.value":4096}])
        );
        assert_eq!(
            reply,
            json!({"version-rolling":true,"version-rolling.mask":"00003000","subscribe-extranonce":true,"minimum-difficulty":true})
        );
    }

    #[test]
    fn replay_cannot_change_negotiated_extensions_or_expand_version_bits() {
        let request = json!({"method":"mining.configure","params":[["version-rolling","subscribe-extranonce"],{"version-rolling.mask":"0000f000","version-rolling.min-bit-count":1}]});
        let agreed = json!({"version-rolling":true,"version-rolling.mask":"0000e000","subscribe-extranonce":true});
        let mut hs = Handshake::default();
        hs.record(request, &mut json!({"result":agreed}), &mut Work::default())
            .unwrap();
        let mut incompatible = agreed.clone();
        incompatible["subscribe-extranonce"] = json!(false);
        assert!(
            hs.confirm_replayed_config(incompatible)
                .unwrap_err()
                .is::<Incompatible>()
        );
        let mut invalid = agreed.clone();
        invalid["version-rolling.mask"] = json!("f0000000");
        assert!(hs.confirm_replayed_config(invalid).is_err());
        assert_eq!(hs.configure.unwrap().1, agreed);
    }

    #[test]
    fn malformed_header_fields_do_not_replace_an_existing_job() {
        let (mut work, mut hs) = subscription("ab", 2);
        let original = announce(&mut work, &mut hs, job("a", true));
        for (field, invalid) in [
            (1, json!("00".repeat(31))),
            (1, json!("ZZ".repeat(32))),
            (2, json!("")),
            (3, json!("a")),
            (3, json!(null)),
            (3, json!("xy")),
            (4, json!({})),
            (4, json!(["ab".repeat(31)])),
            (4, json!([null])),
            (5, json!("00")),
            (6, json!("0001000g")),
            (7, json!(12345)),
        ] {
            let mut bad = job("bad", true);
            bad["params"][field] = invalid;
            assert!(
                work.translate_notification(&mut hs, bad, 7, 10).is_err(),
                "field {field}"
            );
        }
        assert!(
            work.submit(&mut share(&original["params"][0], "0011"))
                .is_ok()
        );
    }

    #[test]
    fn malformed_job_params_and_difficulty_are_errors() {
        let (mut work, mut hs) = subscription("", 2);
        for bad in [
            notification("mining.notify", json!([])),
            notification("mining.set_difficulty", json!([-1])),
            notification("mining.set_difficulty", json!(["high"])),
            notification("mining.set_extranonce", json!(["gg", 4])),
        ] {
            assert!(work.translate_notification(&mut hs, bad, 7, 10).is_err());
        }
    }
}
