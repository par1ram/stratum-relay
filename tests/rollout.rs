//! Roll out and expand a real fleet against private loopback TCP listeners.
use std::{
    fmt::Write,
    net::{SocketAddr, TcpListener as Reservation},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use futures_util::future::join_all;
use stratum_relay::{control, rpc};
use tokio::{
    io::AsyncReadExt,
    net::{TcpListener, TcpStream},
    time::{sleep, timeout},
};
use tokio_util::sync::CancellationToken;

struct Process(Child);
impl Process {
    fn start(mode: &str, path: &Path) -> Self {
        Self(
            Command::new(env!("CARGO_BIN_EXE_stratum-relay"))
                .arg(mode)
                .arg(path)
                .env_remove("STRATUM_CLUSTER_TOKEN")
                .env("RUST_LOG", "error")
                .stdout(Stdio::null())
                .spawn()
                .unwrap(),
        )
    }
}
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[derive(Default)]
struct Counts {
    active: AtomicUsize,
    peak: AtomicUsize,
    accepted: AtomicUsize,
}
struct Pool {
    address: SocketAddr,
    counts: Arc<Counts>,
    stop: CancellationToken,
}
impl Pool {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let counts = Arc::new(Counts::default());
        let stop = CancellationToken::new();
        let observed = counts.clone();
        let cancel = stop.clone();
        tokio::spawn(async move {
            loop {
                let mut socket = tokio::select! {
                    _ = cancel.cancelled() => break,
                    result = listener.accept() => result.unwrap().0,
                };
                let counts = observed.clone();
                let stop = cancel.clone();
                let active = counts.active.fetch_add(1, Ordering::SeqCst) + 1;
                counts.peak.fetch_max(active, Ordering::SeqCst);
                counts.accepted.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    let mut buf = [0; 1024];
                    loop {
                        tokio::select! {
                            _ = stop.cancelled() => break,
                            amount = socket.read(&mut buf) => if !matches!(amount, Ok(n) if n > 0) { break; },
                        }
                    }
                    counts.active.fetch_sub(1, Ordering::SeqCst);
                });
            }
        });
        Self {
            address,
            counts,
            stop,
        }
    }
}
impl Drop for Pool {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

struct Node {
    path: PathBuf,
    control: SocketAddr,
    inlets: Vec<SocketAddr>,
}
fn node(
    dir: &Path,
    index: usize,
    addresses: &[SocketAddr],
    fleet: SocketAddr,
    pools: &[Pool],
) -> Node {
    let (control, inlets) = addresses.split_first().unwrap();
    let mut config = format!(
        r#"
control = "{control}"
balance_interval_secs = 1
retry_ms = 250
circuit_failures = 128
[cluster]
endpoint = "http://{fleet}"
[upstream_dials]
per_second = 1
burst = 2
max_in_flight = 4
[pool_limits]
connections = 16
frames_per_second = 4096
bytes_per_second = 16777216
"#
    );
    for (i, address) in inlets.iter().enumerate() {
        writeln!(config, "[[inlets]]\nname = \"source-{i}\"\nlisten = \"{address}\"\ninitial_pool = \"pool-{i}\"\nsession_ceiling_hps = 100").unwrap();
    }
    for (i, pool) in pools.iter().enumerate() {
        writeln!(
            config,
            "[[pools]]\nname = \"pool-{i}\"\naddress = \"{}\"",
            pool.address
        )
        .unwrap();
        if i < inlets.len() {
            writeln!(config, "target_hps = 200.0").unwrap();
        }
    }
    let path = dir.join(format!("relay-{index}.toml"));
    std::fs::write(&path, config).unwrap();
    Node {
        path,
        control: *control,
        inlets: inlets.to_vec(),
    }
}

async fn ready(node: &Node) {
    let mut client = control::client(node.control).unwrap();
    timeout(Duration::from_secs(8), async {
        while client.snapshot(rpc::Empty {}).await.is_err() {
            sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .expect("relay control failed to start");
}

async fn connect_clients(nodes: &[Node], targets: &[usize], per_node: usize) -> Vec<TcpStream> {
    let addresses: Vec<_> = (0..per_node)
        .flat_map(|_| {
            targets
                .iter()
                .flat_map(|&target| nodes.iter().map(move |node| node.inlets[target]))
        })
        .collect();
    join_all(addresses.into_iter().map(TcpStream::connect))
        .await
        .into_iter()
        .collect::<Result<_, _>>()
        .unwrap()
}

async fn attempts(nodes: &[Node], target: usize) -> u64 {
    let mut total = 0;
    for node in nodes {
        let mut client = control::client(node.control).unwrap();
        let snapshot = client.snapshot(rpc::Empty {}).await.unwrap().into_inner();
        total += snapshot.pools[target].tcp_dial_attempts;
    }
    total
}

async fn rollout(targets: usize) {
    let pools = join_all((0..=targets).map(|_| Pool::start())).await;
    let dir = tempfile::tempdir().unwrap();
    let ports: Vec<_> = (0..1 + 3 * (targets + 1))
        .map(|_| Reservation::bind("127.0.0.1:0").unwrap())
        .collect();
    let addresses: Vec<_> = ports.iter().map(|p| p.local_addr().unwrap()).collect();
    let fleet = addresses[0];
    let nodes: Vec<_> = addresses[1..]
        .chunks_exact(targets + 1)
        .enumerate()
        .map(|(i, a)| node(dir.path(), i, a, fleet, &pools))
        .collect();
    drop(ports);
    let coordinator = Process::start("balancer", &nodes[0].path);
    let _first = Process::start("relay", &nodes[0].path);
    let _second = Process::start("relay", &nodes[1].path);
    join_all(nodes[..2].iter().map(ready)).await;
    let all: Vec<_> = (0..targets).collect();
    // Four miners per target reach two replicas while the coordinator
    // is still in its startup fence. Keep all miners connected after admission.
    let mut clients = connect_clients(&nodes[..2], &all, 2).await;
    timeout(Duration::from_secs(28), async {
        while !pools[..targets]
            .iter()
            .all(|p| p.counts.active.load(Ordering::SeqCst) == 2)
        {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "did not fill {targets} targets, witness {:?}",
            pools
                .iter()
                .map(|p| p.counts.peak.load(Ordering::SeqCst))
                .collect::<Vec<_>>()
        )
    });

    let _third = Process::start("relay", &nodes[2].path);
    ready(&nodes[2]).await;
    clients.extend(connect_clients(&nodes[2..], &all, 2).await);
    sleep(Duration::from_millis(1500)).await;
    for pool in &pools[..targets] {
        assert_eq!(pool.counts.peak.load(Ordering::SeqCst), 2);
    }
    assert!(pools[targets].counts.peak.load(Ordering::SeqCst) <= 16);
    let mut observer =
        rpc::fleet_control_client::FleetControlClient::connect(format!("http://{fleet}"))
            .await
            .unwrap();
    let view = observer.status(rpc::Empty {}).await.unwrap().into_inner();
    assert_eq!(view.pools.len(), targets + 1);
    let mut reserved_total = 0;
    for (i, p) in view.pools.iter().take(targets).enumerate() {
        assert_eq!(p.name, format!("pool-{i}"));
        let admission = p.admission.as_ref().unwrap();
        assert_eq!(admission.live_slots, 2);
        assert_eq!(admission.reserved_hps, "200");
        reserved_total += admission.reserved_hps.parse::<usize>().unwrap();
    }
    assert_eq!(reserved_total, 200 * targets);

    // Take one target offline while all three replicas remain under load.
    let failed = targets - 1;
    let start = Instant::now();
    let before = attempts(&nodes, failed).await;
    pools[failed].stop.cancel();
    clients.extend(connect_clients(&nodes, &[failed], 2).await);
    timeout(Duration::from_secs(12), async {
        while attempts(&nodes, failed).await == before {
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("no physical attempts against offline pool");
    sleep(Duration::from_millis(1600)).await;
    let retried = attempts(&nodes, failed).await - before;
    let elapsed = start.elapsed();
    // Account for up to one second of dispatch latency for an in-transit grant.
    let envelope = 2 + elapsed.as_secs() + 1;
    assert!(
        retried <= envelope,
        "{retried} attempts in {elapsed:?}, envelope {envelope}"
    );
    for pool in &pools[..targets] {
        assert!(pool.counts.peak.load(Ordering::SeqCst) <= 2);
    }
    println!(
        "{targets} capped pools, 3 relay processes, {} miners; peak=2/target; offline retries={retried} elapsed={elapsed:?}",
        clients.len()
    );
    if targets == 10 {
        drop(coordinator);
        clients.extend(connect_clients(&nodes, &all, 1).await);
        timeout(Duration::from_secs(14), async {
            while pools
                .iter()
                .any(|p| p.counts.active.load(Ordering::SeqCst) != 0)
            {
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("lease expiry did not close idle pool sockets during coordinator outage");
        let accepted: usize = pools
            .iter()
            .map(|p| p.counts.accepted.load(Ordering::SeqCst))
            .sum();
        let _replacement = Process::start("balancer", &nodes[0].path);
        sleep(Duration::from_millis(500)).await;
        assert_eq!(
            accepted,
            pools
                .iter()
                .map(|p| p.counts.accepted.load(Ordering::SeqCst))
                .sum::<usize>()
        );
        timeout(Duration::from_secs(30), async {
            while pools[..failed]
                .iter()
                .any(|p| p.counts.active.load(Ordering::SeqCst) != 2)
            {
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("surviving target pools did not refill after coordinator restart");
        assert!(
            pools[..targets]
                .iter()
                .all(|p| p.counts.peak.load(Ordering::SeqCst) <= 2)
        );
    }
    drop(clients);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn five_target_rollout_and_pool_failure() {
    rollout(5).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ten_target_rollout_and_pool_failure() {
    rollout(10).await;
}
