//! Exercise the public cluster API and the processes operators actually start.
use std::{
    net::{SocketAddr, TcpListener as Reservation},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::Duration,
};

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use stratum_relay::rpc::{self, fleet_control_client::FleetControlClient};
use tempfile::tempdir;
use tokio::{
    net::{TcpListener, TcpStream},
    time::{sleep, timeout},
};
use tokio_util::codec::{Framed, LinesCodec};
use tonic::transport::Channel;

const BIN: &str = env!("CARGO_BIN_EXE_stratum-relay");
type Fleet = FleetControlClient<Channel>;
type Miner = Framed<TcpStream, LinesCodec>;

struct Process(Child);
impl Process {
    fn start(mode: &str, config: &Path) -> Self {
        Self::start_logged(mode, config, None)
    }
    fn start_logged(mode: &str, config: &Path, log: Option<&Path>) -> Self {
        let mut command = Command::new(BIN);
        command
            .arg(mode)
            .arg(config)
            .env_remove("STRATUM_CLUSTER_TOKEN")
            .env("RUST_LOG", if log.is_some() { "info" } else { "error" })
            .stdout(Stdio::null());
        if let Some(log) = log {
            command
                .env("NO_COLOR", "1")
                .stderr(std::fs::File::create(log).unwrap());
        }
        Self(command.spawn().unwrap())
    }
}
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn reserve<const N: usize>() -> [Reservation; N] {
    std::array::from_fn(|_| Reservation::bind("127.0.0.1:0").unwrap())
}

fn config(
    path: PathBuf,
    fleet: SocketAddr,
    miner: SocketAddr,
    control: SocketAddr,
    pools: [SocketAddr; 2],
    target: u64,
) -> PathBuf {
    std::fs::write(
        &path,
        format!(
            r#"
control = "{control}"
balance_interval_secs = 1
ewma_secs = 1
min_samples = 1
move_cooldown_secs = 1
max_moves_per_tick = 4
tolerance_hps = 0.0
[[inlets]]
session_ceiling_hps = {ceiling}
name = "asic"
listen = "{miner}"
initial_pool = "A"
[[pools]]
name = "A"
address = "{a}"
[[pools]]
name = "B"
address = "{b}"
target_hps = {target}.0
[cluster]
endpoint = "http://{fleet}"
listen = "{fleet}"
"#,
            ceiling = target.min(200000000000000),
            a = pools[0],
            b = pools[1]
        ),
    )
    .unwrap();
    path
}

async fn client(endpoint: SocketAddr) -> Fleet {
    timeout(Duration::from_secs(8), async {
        loop {
            if let Ok(peer) = Fleet::connect(format!("http://{endpoint}")).await {
                return peer;
            }
            sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .expect("coordinator did not start")
}

async fn wait_status(
    fleet: &mut Fleet,
    matches: impl Fn(&rpc::FleetStatus) -> bool,
) -> rpc::FleetStatus {
    timeout(Duration::from_secs(12), async {
        loop {
            let status = fleet.status(rpc::Empty {}).await.unwrap().into_inner();
            if matches(&status) {
                return status;
            }
            sleep(Duration::from_millis(80)).await;
        }
    })
    .await
    .expect("cluster state did not converge")
}

fn report(owner: u8, sequence: u64, route: &str) -> rpc::NodeReport {
    let pools = ["A", "B"].map(|name| rpc::Pool {
        name: name.into(),
        protocol: "v1".into(),
        circuit: "closed".into(),
        target_hps: (name == "B").then_some(100.0),
        rate_hps: if name == route { 100.0 } else { 0.0 },
        sessions: u32::from(name == route),
        ..Default::default()
    });
    rpc::NodeReport {
        instance: vec![owner; 16],
        sequence,
        snapshot: Some(rpc::Telemetry {
            pools: pools.into(),
            sessions: vec![rpc::Session {
                id: 7, // same local ID on both owners
                source: "asic".into(),
                protocol: "v1".into(),
                pool: route.into(),
                epoch: if route == "A" { 1 } else { 2 },
                rate_hps: 100.0,
                accepted: 8,
                movable: true,
                ..Default::default()
            }],
            min_samples: 1,
            tolerance_hps: 0.0,
        }),
    }
}

#[tokio::test]
async fn one_global_target_even_if_owner_has_not_yet_applied_its_decision() {
    let dir = tempdir().unwrap();
    let ports = reserve::<5>();
    let [fleet, inlet, control, a, b] = ports.each_ref().map(|p| p.local_addr().unwrap());
    let path = config(
        dir.path().join("relay.toml"),
        fleet,
        inlet,
        control,
        [a, b],
        100,
    );
    drop(ports);
    let _coordinator = Process::start("balancer", &path);
    let mut peer = client(fleet).await;
    wait_status(&mut peer, |s| !s.warming_up).await;
    let left = peer.report(report(1, 1, "A")).await.unwrap().into_inner();
    assert_eq!(left.instance, vec![1; 16]);
    assert_eq!(left.sequence, 1);
    assert_eq!(left.actions.len(), 1);
    let cmd = left.actions[0].first.as_ref().unwrap();
    assert_eq!(
        (cmd.session_id, cmd.expected_epoch, cmd.pool.as_str()),
        (7, 1, "B")
    );
    let right = peer.report(report(2, 1, "A")).await.unwrap().into_inner();
    assert!(
        right.actions.is_empty(),
        "would move the same fleet target twice"
    );
    let view = peer.status(rpc::Empty {}).await.unwrap().into_inner();
    let pool_b = view.pools.iter().find(|p| p.name == "B").unwrap();
    assert_eq!(
        (pool_b.target_hps, pool_b.actual_hps, pool_b.projected_hps),
        (Some(100.0), 0.0, 100.0)
    );
    assert_eq!(view.issued_moves, 1);
    assert!(
        peer.report(report(1, 2, "B"))
            .await
            .unwrap()
            .into_inner()
            .actions
            .is_empty()
    );
    assert!(
        peer.report(report(1, 1, "A")).await.is_err(),
        "old snapshot overwrote a newer route"
    );
    let settled = peer.status(rpc::Empty {}).await.unwrap().into_inner();
    let b = settled.pools.iter().find(|p| p.name == "B").unwrap();
    assert_eq!(
        (b.actual_hps, b.projected_hps, settled.issued_moves),
        (100.0, 100.0, 1)
    );
}

async fn json_read(wire: &mut Miner) -> Value {
    let line = wire.next().await.expect("socket closed").unwrap();
    serde_json::from_str(&line).unwrap()
}

async fn test_pool() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let mut wire = Framed::new(socket, LinesCodec::new());
                while let Some(Ok(line)) = wire.next().await {
                    let msg: Value = serde_json::from_str(&line).unwrap();
                    let method = msg["method"].as_str().unwrap();
                    let result = match method {
                        "mining.subscribe" => json!([[["mining.notify", "s"]], "abcd", 4]),
                        "mining.authorize" | "mining.submit" => json!(true),
                        other => panic!("unexpected pool method {other}"),
                    };
                    if wire
                        .send(json!({"id":msg["id"],"result":result,"error":null}).to_string())
                        .await
                        .is_err()
                    {
                        break;
                    }
                    if method == "mining.authorize" {
                        let notify = json!({"id":null,"method":"mining.notify","params":["job","00".repeat(32),"01","ff",[],"20000000","1d00ffff","66334455",true]});
                        if wire.send(notify.to_string()).await.is_err() {
                            break;
                        }
                    }
                }
            });
        }
    });
    address
}

async fn job(wire: &mut Miner) -> Value {
    loop {
        let msg = json_read(wire).await;
        if msg["method"] == "mining.notify" {
            return msg["params"][0].clone();
        }
    }
}

async fn call(wire: &mut Miner, id: u64, method: &str, params: Value) -> Value {
    wire.send(json!({"id":id,"method":method,"params":params}).to_string())
        .await
        .unwrap();
    let reply = json_read(wire).await;
    assert_eq!(reply["id"], id);
    assert!(reply["error"].is_null(), "{reply}");
    reply["result"].clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_relays_join_expire_and_fence_upstream_during_coordinator_restart() {
    timeout(Duration::from_secs(36), async {
        let pools = [test_pool().await, test_pool().await];
        let dir = tempdir().unwrap();
        let ports = reserve::<5>();
        let [fleet, inlet1, control1, inlet2, control2] =
            ports.each_ref().map(|p| p.local_addr().unwrap());
        let target = 1_000_000_000_000_000_000;
        let first = config(
            dir.path().join("node-1.toml"),
            fleet,
            inlet1,
            control1,
            pools,
            target,
        );
        let second = config(
            dir.path().join("node-2.toml"),
            fleet,
            inlet2,
            control2,
            pools,
            target,
        );
        drop(ports);
        let coordinator_log = dir.path().join("coordinator.log");
        let relay_log = dir.path().join("relay.log");
        let coordinator = Process::start_logged("balancer", &first, Some(&coordinator_log));
        let _first = Process::start_logged("relay", &first, Some(&relay_log));
        let mut peer = client(fleet).await;
        let one = wait_status(&mut peer, |s| s.nodes.len() == 1).await;
        let first_id = one.nodes[0].instance.clone();

        // This node was not in a membership file at coordinator startup.
        let second_relay = Process::start("relay", &second);
        wait_status(&mut peer, |s| s.nodes.len() == 2).await;
        let mut wire = Framed::new(TcpStream::connect(inlet1).await.unwrap(), LinesCodec::new());
        assert_eq!(
            call(&mut wire, 1, "mining.subscribe", json!([])).await[2],
            4
        );
        assert_eq!(
            call(
                &mut wire,
                2,
                "mining.authorize",
                json!(["account.asic", "x"])
            )
            .await,
            true
        );
        let initial_job = job(&mut wire).await;
        assert_eq!(
            call(
                &mut wire,
                3,
                "mining.submit",
                json!([
                    "account.asic",
                    initial_job,
                    "01020304",
                    "66334455",
                    "00000001"
                ])
            )
            .await,
            true
        );
        // Reports must reach the coordinator and its decision must reach the
        // actual session mailbox; neither fake metrics nor a manual move suffice.
        let moved_job = job(&mut wire).await;
        assert_ne!(moved_job, initial_job);
        let snapshot = stratum_relay::control::client(control1)
            .unwrap()
            .snapshot(rpc::Empty {})
            .await
            .unwrap()
            .into_inner();
        assert_eq!(snapshot.sessions[0].pool, "B");

        for (request, nonce) in [(11, "0000000b"), (12, "0000000c")] {
            assert_eq!(
                call(
                    &mut wire,
                    request,
                    "mining.submit",
                    json!(["account.asic", moved_job, "01020304", "66334455", nonce])
                )
                .await,
                true
            );
        }
        let coordinator_events = std::fs::read_to_string(&coordinator_log).unwrap();
        let relay_events = std::fs::read_to_string(&relay_log).unwrap();
        let decision = coordinator_events
            .lines()
            .find(|line| line.contains("stage=\"decision\""))
            .unwrap();
        let key = decision
            .split_whitespace()
            .find(|f| f.starts_with("handoff_id="))
            .unwrap();
        assert!(key.contains(&first_id));
        let stages: Vec<_> = relay_events
            .lines()
            .filter(|line| line.contains(key))
            .filter_map(|line| {
                line.split_whitespace()
                    .find_map(|f| f.strip_prefix("stage="))
            })
            .collect();
        assert_eq!(
            stages,
            ["\"admitted\"", "\"activated\"", "\"first_accepted\""]
        );

        drop(second_relay);
        let after_expiry =
            wait_status(&mut peer, |s| s.nodes.len() == 1 && s.expired_nodes >= 1).await;
        assert_eq!(after_expiry.nodes[0].instance, first_id);
        let cli = Command::new(BIN)
            .env_remove("STRATUM_CLUSTER_TOKEN")
            .arg("cluster-status")
            .arg(&first)
            .output()
            .unwrap();
        assert!(
            cli.status.success(),
            "{}",
            String::from_utf8_lossy(&cli.stderr)
        );
        let status: Value = serde_json::from_slice(&cli.stdout).unwrap();
        assert_eq!(status["nodes"].as_array().unwrap().len(), 1);

        drop(coordinator);
        // A pre-existing TCP session must not spend fresh upstream credit after
        // the authority disappears. Let any earlier traffic credit expire.
        tokio::time::sleep(Duration::from_millis(350)).await;
        wire.send(
            json!({"id":4,"method":"mining.submit","params":["account.asic",
            moved_job,"01020304","66334455","00000002"]})
            .to_string(),
        )
        .await
        .unwrap();
        let reply = timeout(Duration::from_secs(2), wire.next())
            .await
            .expect("unfenced submit");
        if let Some(Ok(line)) = reply {
            let frame: Value = serde_json::from_str(&line).unwrap();
            assert!(
                frame["result"] != true,
                "expired credit authorized another share"
            );
        }
        let _replacement = Process::start("balancer", &first);
        let mut recovered = client(fleet).await;
        let once_again = wait_status(&mut recovered, |s| s.nodes.len() == 1 && !s.warming_up).await;
        assert_eq!(once_again.nodes[0].instance, first_id);
        assert_eq!(once_again.issued_moves, 0);
    })
    .await
    .expect("real cluster did not recover within deadline");
}

/// Synchronized container starts can align report ticks. Measure arrivals at
/// full snapshot size; capacity is a benchmark result, not a timing assertion.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "coordinator admission measurement, 16 simultaneous 4096-session reporters"]
async fn simultaneous_full_reports() {
    use std::{collections::BTreeMap, sync::Arc, time::Instant};
    use tokio::{sync::Barrier, task::JoinSet};

    const NODES: u8 = 16;
    const SESSIONS: u64 = 4096;
    let dir = tempdir().unwrap();
    let ports = reserve::<5>();
    let [fleet, inlet, control, a, b] = ports.each_ref().map(|p| p.local_addr().unwrap());
    let path = config(
        dir.path().join("relay.toml"),
        fleet,
        inlet,
        control,
        [a, b],
        100,
    );
    drop(ports);
    let _coordinator = Process(
        Command::new(BIN)
            .arg("balancer")
            .arg(&path)
            .env_remove("STRATUM_CLUSTER_TOKEN")
            .env("RUST_LOG", "error")
            .stdout(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let mut observer = client(fleet).await;
    wait_status(&mut observer, |s| !s.warming_up).await;
    let gate = Arc::new(Barrier::new(usize::from(NODES)));
    let mut tasks = JoinSet::new();
    for owner in 1..=NODES {
        let mut peer = client(fleet).await;
        let gate = gate.clone();
        let mut snapshot = report(owner, 1, "A");
        let view = snapshot.snapshot.as_mut().unwrap();
        let base = view.sessions.pop().unwrap();
        view.sessions = (0..SESSIONS)
            .map(|id| rpc::Session { id, ..base.clone() })
            .collect();
        view.pools[0].sessions = SESSIONS as u32;
        view.pools[0].rate_hps = SESSIONS as f64 * 100.0;
        tasks.spawn(async move {
            gate.wait().await;
            let at = Instant::now();
            let response = peer.report(snapshot).await;
            (
                response
                    .map(|_| ())
                    .map_err(|status| status.code().to_string()),
                at.elapsed(),
            )
        });
    }
    let mut replies = BTreeMap::new();
    let mut times = Vec::new();
    while let Some(join) = tasks.join_next().await {
        let (result, elapsed) = join.unwrap();
        *replies
            .entry(result.err().unwrap_or_else(|| "OK".into()))
            .or_insert(0_u32) += 1;
        times.push(elapsed.as_millis());
    }
    times.sort_unstable();
    let status = observer.status(rpc::Empty {}).await.unwrap().into_inner();
    println!(
        "16 simultaneous reports, 4096 sessions each: {replies:?}; latency p50={} ms, max={} ms; admitted members={}",
        times[times.len() / 2],
        times.last().unwrap(),
        status.nodes.len()
    );
    assert_eq!(times.len(), usize::from(NODES));
    assert_eq!(replies.get("OK"), Some(&u32::from(NODES)));
    assert_eq!(status.nodes.len(), usize::from(NODES));
}
