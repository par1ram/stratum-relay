//! Real CLI processes, HTTP/2 control plane and newline-delimited TCP peers.
use std::{
    net::{SocketAddr, TcpListener as Reservation},
    path::Path,
    process::{Child, Command, Stdio},
    sync::{Arc, Mutex},
    time::Duration,
};

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use stratum_relay::{control, rpc};
use tempfile::TempDir;
use tokio::{
    net::{TcpListener, TcpStream},
    time::{sleep, timeout},
};
use tokio_util::{
    codec::{Framed, LinesCodec},
    sync::CancellationToken,
};

type Wire = Framed<TcpStream, LinesCodec>;

async fn send(wire: &mut Wire, msg: Value) {
    wire.send(msg.to_string()).await.unwrap();
}

async fn read(wire: &mut Wire) -> Value {
    let line = timeout(Duration::from_secs(8), wire.next())
        .await
        .expect("peer timed out")
        .expect("peer disconnected")
        .unwrap();
    serde_json::from_str(&line).unwrap()
}

fn req(id: u64, method: &str, params: Value) -> Value {
    json!({ "id": id, "method": method, "params": params })
}

fn reply(id: &Value, result: Value) -> Value {
    json!({ "id": id, "result": result, "error": null })
}

fn note(method: &str, params: Value) -> Value {
    json!({ "id": null, "method": method, "params": params })
}

#[derive(Default)]
struct Log {
    connects: usize,
    authorized: Vec<String>,
    submit_count: usize,
    submits: Vec<Value>,
}

struct Pool {
    address: SocketAddr,
    stop: CancellationToken,
    log: Arc<Mutex<Log>>,
}

impl Pool {
    async fn start(prefix: &'static str, width: usize) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let stop = CancellationToken::new();
        let log = Arc::new(Mutex::new(Log::default()));
        let cancel = stop.clone();
        let records = log.clone();
        tokio::spawn(async move {
            loop {
                let socket = tokio::select! {
                    _ = cancel.cancelled() => break,
                    result = listener.accept() => result.unwrap().0,
                };
                socket.set_nodelay(true).unwrap();
                records.lock().unwrap().connects += 1;
                let cancel = cancel.clone();
                let records = records.clone();
                tokio::spawn(async move {
                    tokio::select! {
                        _ = cancel.cancelled() => {}
                        _ = run_pool(socket, prefix, width, records) => {}
                    }
                });
            }
        });
        Self { address, stop, log }
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

async fn run_pool(socket: TcpStream, prefix: &str, width: usize, records: Arc<Mutex<Log>>) {
    let mut wire = Framed::new(socket, LinesCodec::new());
    while let Some(Ok(line)) = wire.next().await {
        let msg: Value = serde_json::from_str(&line).unwrap();
        let id = &msg["id"];
        match msg["method"].as_str().unwrap() {
            "mining.subscribe" => {
                send(
                    &mut wire,
                    reply(
                        id,
                        json!([[["mining.notify", "subscription"]], prefix, width]),
                    ),
                )
                .await;
            }
            "mining.authorize" => {
                records
                    .lock()
                    .unwrap()
                    .authorized
                    .push(msg["params"][0].as_str().unwrap().into());
                send(&mut wire, reply(id, json!(true))).await;
                send(&mut wire, note("mining.set_difficulty", json!([1_000_000]))).await;
                // Both pools deliberately assign the same job identifier.
                send(
                    &mut wire,
                    note(
                        "mining.notify",
                        json!([
                            "same",
                            "00".repeat(32),
                            "abcd",
                            "0102",
                            [],
                            "20000000",
                            "1b0404cb",
                            "5f5e1000",
                            false
                        ]),
                    ),
                )
                .await;
            }
            "mining.submit" => {
                {
                    let mut log = records.lock().unwrap();
                    log.submit_count += 1;
                    if log.submits.len() < 16 {
                        log.submits.push(msg.clone());
                    }
                }
                let nonce = msg["params"][4].as_str().unwrap();
                if nonce != "abababab" {
                    send(&mut wire, reply(id, json!(nonce != "deadbeef"))).await;
                }
            }
            _ => panic!("unexpected pool method {}", msg["method"]),
        }
    }
}

struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn process(mode: &str, config: &Path) -> Process {
    Process(
        Command::new(env!("CARGO_BIN_EXE_stratum-relay"))
            .arg(mode)
            .arg(config)
            .env("RUST_LOG", "warn")
            .stdout(Stdio::null())
            .spawn()
            .unwrap(),
    )
}

struct Rig {
    _relay: Process,
    dir: TempDir,
    asic: SocketAddr,
    proxy: SocketAddr,
    grpc: SocketAddr,
    a: Pool,
    b: Pool,
}

impl Rig {
    async fn start() -> Self {
        let a = Pool::start("aa12", 4).await;
        let b = Pool::start("bb34", 6).await;
        let ports = (0..3)
            .map(|_| Reservation::bind("127.0.0.1:0").unwrap())
            .collect::<Vec<_>>();
        let addr = |i: usize| ports[i].local_addr().unwrap();
        let (asic, proxy, grpc) = (addr(0), addr(1), addr(2));
        let dir = TempDir::new().unwrap();
        let file = dir.path().join("relay.toml");
        std::fs::write(
            &file,
            format!(
                r#"
control = "{grpc}"
ewma_secs = 1
balance_interval_secs = 1
move_cooldown_secs = 1
min_samples = 1
tolerance_hps = 0.0
io_timeout_ms = 2500
circuit_failures = 1
circuit_reset_secs = 60
# The throughput fixture exercises the relay data path on private loopback pools.
[pool_limits]
connections=128
frames_per_second=1000000
bytes_per_second=1073741824
[upstream_dials]
per_second=128
burst=128
max_in_flight=128
[[inlets]]
session_ceiling_hps = 200000000000000
name = "asic"
listen = "{asic}"
initial_pool = "A"
[[inlets]]
session_ceiling_hps = 200000000000000
name = "proxy"
listen = "{proxy}"
initial_pool = "B"
[[pools]]
name = "A"
address = "{}"
[[pools]]
name = "B"
address = "{}"
target_hps = 1e17
"#,
                a.address, b.address
            ),
        )
        .unwrap();
        drop(ports);
        let relay = process("relay", &file);
        let rig = Self {
            _relay: relay,
            dir,
            asic,
            proxy,
            grpc,
            a,
            b,
        };
        let mut client = control::client(grpc).unwrap();
        timeout(Duration::from_secs(8), async {
            while client.snapshot(rpc::Empty {}).await.is_err() {
                sleep(Duration::from_millis(30)).await;
            }
        })
        .await
        .expect("gRPC startup");
        rig
    }

    async fn snapshot(&self) -> rpc::Telemetry {
        control::client(self.grpc)
            .unwrap()
            .snapshot(rpc::Empty {})
            .await
            .unwrap()
            .into_inner()
    }
}

async fn mine_at(address: SocketAddr, worker: &str, width: u64) -> (Wire, Value) {
    let socket = TcpStream::connect(address).await.unwrap();
    socket.set_nodelay(true).unwrap();
    let mut wire = Framed::new(socket, LinesCodec::new());
    send(&mut wire, req(1, "mining.subscribe", json!(["rig/1.0"]))).await;
    let sub = read(&mut wire).await;
    assert_eq!(sub["result"][1], "");
    assert_eq!(sub["result"][2], width);
    send(&mut wire, req(2, "mining.authorize", json!([worker, "x"]))).await;
    assert_eq!(read(&mut wire).await["result"], true);
    let job = next_job(&mut wire).await;
    (wire, job)
}

async fn next_job(wire: &mut Wire) -> Value {
    loop {
        let msg = read(wire).await;
        if msg["method"] == "mining.notify" {
            return msg["params"].clone();
        }
        assert!(
            msg["method"] == "mining.set_difficulty" || msg["method"] == "mining.set_extranonce",
            "unexpected notification {msg}"
        );
    }
}

async fn submit(w: &mut Wire, id: u64, worker: &str, job: &Value, nonce2: &str, nonce: &str) {
    send(
        w,
        req(
            id,
            "mining.submit",
            json!([worker, job[0], nonce2, "5f5e1000", nonce]),
        ),
    )
    .await;
}

#[tokio::test]
async fn miner_disconnect_counts_only_its_unanswered_submits() {
    let rig = Rig::start().await;
    let (mut miner, job) = mine_at(rig.asic, "mine.asic", 4).await;
    submit(&mut miner, 3, "mine.asic", &job, "01234567", "deadbeef").await;
    assert_eq!(read(&mut miner).await["result"], false);
    submit(&mut miner, 4, "mine.asic", &job, "01234567", "abababab").await;
    timeout(Duration::from_secs(2), async {
        while rig.a.log.lock().unwrap().submit_count < 2 {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    drop(miner);
    timeout(Duration::from_secs(2), async {
        loop {
            let view = rig.snapshot().await;
            if view.sessions.is_empty() {
                let pool = view.pools.iter().find(|p| p.name == "A").unwrap();
                assert_eq!((pool.rejected_shares, pool.unresolved_submits), (1, 1));
                break;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn pool_outage_replays_auth_and_preserves_an_independent_proxy() {
    let rig = Rig::start().await;
    let (mut asic, old) = mine_at(rig.asic, "mine.asic", 4).await;
    let (mut proxy, stable) = mine_at(rig.proxy, "mine.proxy", 6).await;
    assert_eq!(old[2], "abcdaa12");
    assert_eq!(stable[2], "abcdbb34");

    submit(&mut asic, 3, "mine.asic", &old, "01234567", "00000001").await;
    assert_eq!(read(&mut asic).await["result"], true);
    submit(&mut asic, 4, "mine.asic", &old, "01234567", "abababab").await;
    timeout(Duration::from_secs(2), async {
        while rig.a.log.lock().unwrap().submits.len() != 2 {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    rig.a.stop.cancel();
    let unknown = read(&mut asic).await;
    assert_eq!(unknown["id"], 4);
    assert!(unknown["error"][1].as_str().unwrap().contains("unknown"));
    let new = next_job(&mut asic).await;
    assert_ne!(old[0], new[0]);
    assert_eq!(new[8], true);
    assert_eq!(new[2], "abcdbb340000");

    submit(&mut asic, 5, "mine.asic", &old, "01234567", "00000002").await;
    assert_eq!(read(&mut asic).await["error"][0], 21);
    submit(&mut asic, 6, "mine.asic", &new, "01234567", "00000003").await;
    assert_eq!(read(&mut asic).await["result"], true);
    submit(
        &mut proxy,
        3,
        "mine.proxy",
        &stable,
        "aabbccddeeff",
        "00000004",
    )
    .await;
    assert_eq!(read(&mut proxy).await["result"], true);

    let telemetry = rig.snapshot().await;
    assert_eq!(
        telemetry
            .pools
            .iter()
            .find(|p| p.name == "A")
            .unwrap()
            .unresolved_submits,
        1
    );
    assert_eq!(
        telemetry
            .pools
            .iter()
            .find(|p| p.name == "B")
            .unwrap()
            .unresolved_submits,
        0
    );
    let session = telemetry
        .sessions
        .iter()
        .find(|s| s.source == "asic")
        .unwrap();
    assert_eq!(
        (
            session.pool.as_str(),
            session.epoch,
            session.accepted,
            session.rejected
        ),
        ("B", 2, 2, 1)
    );
    assert!(session.rate_hps > 0.0);
    assert_eq!(
        telemetry
            .sessions
            .iter()
            .find(|s| s.source == "proxy")
            .unwrap()
            .epoch,
        1
    );
    assert_eq!(
        telemetry
            .pools
            .iter()
            .find(|p| p.name == "A")
            .unwrap()
            .circuit,
        "open"
    );
    let b = rig.b.log.lock().unwrap();
    assert_eq!(b.connects, 2);
    assert_eq!(b.authorized, ["mine.proxy", "mine.asic"]);
    assert_eq!(b.submits.len(), 2);
    assert_eq!(b.submits[0]["params"][1], "same");
    assert_eq!(b.submits[0]["params"][2], "000001234567");
    assert_eq!(b.submits[1]["params"][2], "aabbccddeeff");
}

#[tokio::test]
async fn separate_balancer_moves_live_work_and_cli_checks_epoch() {
    let rig = Rig::start().await;
    let (mut miner, old) = mine_at(rig.asic, "mine.worker", 4).await;
    submit(&mut miner, 3, "mine.worker", &old, "00000000", "deadbeef").await;
    assert_eq!(read(&mut miner).await["result"], false);
    assert_eq!(rig.snapshot().await.sessions[0].rate_hps, 0.0);
    submit(&mut miner, 4, "mine.worker", &old, "00000000", "00000001").await;
    assert_eq!(read(&mut miner).await["result"], true);
    let file = rig.dir.path().join("relay.toml");
    let balancer = process("balancer", &file);
    let new = next_job(&mut miner).await;
    assert_ne!(old[0], new[0]);
    drop(balancer);
    let status = Command::new(env!("CARGO_BIN_EXE_stratum-relay"))
        .arg("status")
        .arg(&file)
        .output()
        .unwrap();
    assert!(
        status.status.success(),
        "{}",
        String::from_utf8_lossy(&status.stderr)
    );
    let view: Value = serde_json::from_slice(&status.stdout).unwrap();
    let session = &view["sessions"][0];
    assert_eq!(session["pool"], "B");
    let mut client = control::client(rig.grpc).unwrap();
    let stale = rpc::MoveCommand {
        session_id: session["id"].as_u64().unwrap(),
        expected_epoch: 1,
        pool: "A".into(),
    };
    assert_eq!(
        client.r#move(stale).await.unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
    let result = Command::new(env!("CARGO_BIN_EXE_stratum-relay"))
        .arg("move")
        .arg(&file)
        .arg(session["id"].to_string())
        .arg(session["epoch"].to_string())
        .arg("A")
        .output()
        .unwrap();
    assert!(result.status.success());
    assert_eq!(String::from_utf8(result.stdout).unwrap().trim(), "queued");
    let back = next_job(&mut miner).await;
    assert_eq!(back[2], "abcdaa12");
    submit(&mut miner, 5, "mine.worker", &back, "11223344", "00000003").await;
    assert_eq!(read(&mut miner).await["result"], true);
    let view = rig.snapshot().await;
    assert_eq!(view.sessions[0].accepted, 2);
    let primary = view.pools.iter().find(|p| p.name == "A").unwrap();
    // Two accepted submits and one rejection all came from the mock V1 pool.
    assert_eq!(primary.v1_submit_response.as_ref().unwrap().count, 3);
    for p in &view.pools {
        assert_eq!(p.handoff_activation.as_ref().unwrap().count, 1);
    }
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut socket = TcpStream::connect(rig.grpc).await.unwrap();
    socket
        .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut metrics = String::new();
    timeout(Duration::from_secs(2), socket.read_to_string(&mut metrics))
        .await
        .unwrap()
        .unwrap();
    assert!(
        metrics
            .contains("stratum_pool_v1_submit_response_seconds_bucket{pool=\"A\",le=\"+Inf\"} 3")
    );
    assert!(metrics.contains("stratum_pool_handoff_activation_seconds_count{pool=\"B\"} 1"));
    assert!(metrics.contains("stratum_pool_unresolved_submits_total{pool=\"A\"} 0"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "loopback load measurement; run explicitly in release mode"]
async fn synthetic_share_load() {
    const CONNECTIONS: usize = 64;
    const PER_CONNECTION: u64 = 1024;
    let rig = Rig::start().await;
    let barrier = Arc::new(tokio::sync::Barrier::new(CONNECTIONS + 1));
    let mut miners = tokio::task::JoinSet::new();
    for n in 0..CONNECTIONS {
        let start = barrier.clone();
        let (addr, width) = if n % 2 == 0 {
            (rig.asic, 4)
        } else {
            (rig.proxy, 6)
        };
        miners.spawn(async move {
            let worker = format!("load.{n}");
            let (mut wire, job) = mine_at(addr, &worker, width).await;
            let en2 = "00".repeat(width as usize);
            start.wait().await;
            for k in 0..PER_CONNECTION {
                let id = k + 3;
                submit(&mut wire, id, &worker, &job, &en2, &format!("{k:08x}")).await;
                let reply = read(&mut wire).await;
                assert_eq!(reply["id"], id);
                assert_eq!(reply["result"], true);
            }
            wire
        });
    }
    timeout(Duration::from_secs(30), barrier.wait())
        .await
        .expect("all miners subscribed");
    let started = std::time::Instant::now();
    let mut connections = Vec::new();
    while let Some(done) = miners.join_next().await {
        connections.push(done.unwrap());
    }
    let elapsed = started.elapsed().as_secs_f64();
    let expected = CONNECTIONS as u64 * PER_CONNECTION;
    let view = rig.snapshot().await;
    assert_eq!(view.sessions.len(), CONNECTIONS);
    assert_eq!(
        view.sessions.iter().map(|s| s.accepted).sum::<u64>(),
        expected
    );
    assert_eq!(view.sessions.iter().map(|s| s.rejected).sum::<u64>(), 0);
    for pool in [&rig.a, &rig.b] {
        assert_eq!(pool.log.lock().unwrap().submit_count, expected as usize / 2);
    }
    println!(
        "{CONNECTIONS} sessions, {expected} confirmed shares, {elapsed:.3}s, {:.0} shares/s (loopback, mock difficulty 1000000)",
        expected as f64 / elapsed
    );
}

#[tokio::test]
async fn grpc_exchange_preserves_both_workers_and_rejects_an_old_epoch() {
    let rig = Rig::start().await;
    let (mut asic, _) = mine_at(rig.asic, "mine.small", 4).await;
    let (mut proxy, _) = mine_at(rig.proxy, "mine.large", 6).await;
    send(&mut proxy, req(3, "mining.extranonce.subscribe", json!([]))).await;
    assert_eq!(read(&mut proxy).await["result"], true);

    let snapshot = rig.snapshot().await;
    let mut swap = rpc::ExchangeCommand::default();
    for s in snapshot.sessions {
        let target = if s.pool == "A" { "B" } else { "A" };
        let cmd = rpc::MoveCommand {
            session_id: s.id,
            expected_epoch: s.epoch,
            pool: target.into(),
        };
        if s.pool == "A" {
            swap.first = Some(cmd);
        } else {
            swap.second = Some(cmd);
        }
    }
    let mut client = control::client(rig.grpc).unwrap();
    let mut stale = swap.clone();
    stale.second.as_mut().unwrap().expected_epoch += 1;
    assert_eq!(
        client.exchange(stale).await.unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
    assert!(
        rig.snapshot()
            .await
            .sessions
            .iter()
            .all(|s| s.epoch == 1 && !s.move_pending)
    );
    assert_eq!(
        client.exchange(swap).await.unwrap().into_inner().outcome,
        "queued"
    );
    let (new_b, new_a) = tokio::join!(next_job(&mut asic), next_job(&mut proxy));
    assert_eq!(new_b[2], "abcdbb340000");
    assert_eq!(new_a[2], "abcdaa12");
    submit(&mut asic, 5, "mine.small", &new_b, "12345678", "00000001").await;
    submit(&mut proxy, 5, "mine.large", &new_a, "87654321", "00000002").await;
    assert_eq!(read(&mut asic).await["result"], true);
    assert_eq!(read(&mut proxy).await["result"], true);
    assert!(
        rig.snapshot()
            .await
            .sessions
            .iter()
            .all(|s| s.epoch == 2 && s.accepted == 1)
    );
}
