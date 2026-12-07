//! Observe normal SV1 requests at the pool across two separately launched relays.
use std::{
    net::{SocketAddr, TcpListener as Reservation},
    path::Path,
    process::{Child, Command, Stdio},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    time::{sleep, timeout},
};

struct Process(Child);
impl Process {
    fn start(mode: &str, path: &Path) -> Self {
        Self(
            Command::new(env!("CARGO_BIN_EXE_stratum-relay"))
                .args([mode])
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

struct Receipt {
    at: Instant,
    bytes: usize,
    difficulty: u64,
}
type Receipts = Arc<Mutex<Vec<Receipt>>>;

async fn record_pool(listener: TcpListener, receipts: Receipts) {
    loop {
        let socket = listener.accept().await.unwrap().0;
        let receipts = receipts.clone();
        tokio::spawn(async move {
            let mut socket = BufReader::new(socket);
            let mut frame = String::new();
            while let Ok(n) = socket.read_line(&mut frame).await {
                if n == 0 {
                    break;
                }
                let msg: Value = serde_json::from_str(&frame).unwrap();
                match msg["method"].as_str().unwrap() {
                    "mining.subscribe" => {
                        let ack = json!({"id":msg["id"], "result":[[], "01", 4], "error":null});
                        socket
                            .get_mut()
                            .write_all(format!("{ack}\n").as_bytes())
                            .await
                            .unwrap();
                    }
                    "mining.suggest_difficulty" => {
                        receipts.lock().unwrap().push(Receipt {
                            at: Instant::now(),
                            bytes: n,
                            difficulty: msg["params"][0].as_u64().unwrap(),
                        });
                    }
                    method => panic!("unexpected pool method {method}"),
                }
                frame.clear();
            }
        });
    }
}
async fn miner(addr: SocketAddr) -> TcpStream {
    let mut stream = loop {
        if let Ok(stream) = TcpStream::connect(addr).await {
            break stream;
        }
        sleep(Duration::from_millis(30)).await;
    };
    stream.set_nodelay(true).unwrap();
    stream
        .write_all(b"{\"id\":1,\"method\":\"mining.subscribe\",\"params\":[]}\n")
        .await
        .unwrap();
    let mut reply = String::new();
    BufReader::new(&mut stream)
        .read_line(&mut reply)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&reply).unwrap()["result"][2],
        4
    );
    stream
}
fn notification(difficulty: u64) -> String {
    format!(
        "{}\n",
        json!({"id":null,"method":"mining.suggest_difficulty","params":[difficulty]})
    )
}
async fn metrics(addr: SocketAddr) -> String {
    let mut connection = TcpStream::connect(addr).await.unwrap();
    connection
        .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut response = String::new();
    connection.read_to_string(&mut response).await.unwrap();
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    response
}

async fn check_limits(frames: usize, bytes: usize) {
    let pool = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pool_addr = pool.local_addr().unwrap();
    let receipts = Receipts::default();
    let pool_task = tokio::spawn(record_pool(pool, receipts.clone()));
    let ports: [_; 5] = std::array::from_fn(|_| Reservation::bind("127.0.0.1:0").unwrap());
    let [fleet, inlet_a, control_a, inlet_b, control_b] =
        ports.each_ref().map(|p| p.local_addr().unwrap());
    let dir = tempfile::tempdir().unwrap();
    let paths = [(inlet_a, control_a), (inlet_b, control_b)].map(|(inlet, control)| {
        let path = dir.path().join(format!("{}.toml", control.port()));
        std::fs::write(
            &path,
            format!(
                r#"
control="{control}"
balance_interval_secs=1
retry_ms=100
[cluster]
endpoint="http://{fleet}"
[pool_limits]
connections=8
frames_per_second={frames}
bytes_per_second={bytes}
[[inlets]]
name="asic"
listen="{inlet}"
initial_pool="witness"
[[pools]]
name="witness"
address="{pool_addr}"
"#
            ),
        )
        .unwrap();
        path
    });
    drop(ports);
    let coordinator = Process::start("balancer", &paths[0]);
    let _a = Process::start("relay", &paths[0]);
    let _b = Process::start("relay", &paths[1]);
    let (mut a, mut b) = tokio::join!(miner(inlet_a), miner(inlet_b));
    // Exclude the two subscriptions from the observed one-second budgets.
    sleep(Duration::from_millis(1500)).await;
    let first_frame = notification(100);
    let second_frame = notification(200);
    let (first, second) = tokio::join!(
        a.write_all(first_frame.as_bytes()),
        b.write_all(second_frame.as_bytes())
    );
    first.unwrap();
    second.unwrap();
    while receipts.lock().unwrap().len() < 2 {
        sleep(Duration::from_millis(5)).await;
    }
    let to_a: String = (101..106).map(notification).collect();
    let to_b: String = (201..206).map(notification).collect();
    let (first, second) = tokio::join!(a.write_all(to_a.as_bytes()), b.write_all(to_b.as_bytes()));
    first.unwrap();
    second.unwrap();
    sleep(Duration::from_millis(350)).await;
    {
        let receipts = receipts.lock().unwrap();
        assert!(
            (3..12).contains(&receipts.len()),
            "accepted {} of 12",
            receipts.len()
        );
        assert!(
            receipts.iter().any(|r| r.difficulty == 100)
                && receipts.iter().any(|r| r.difficulty == 200)
        );
        for (i, end) in receipts.iter().enumerate() {
            let window: Vec<_> = receipts[..=i]
                .iter()
                .filter(|r| end.at.duration_since(r.at) < Duration::from_secs(1))
                .collect();
            assert!(
                window.len() <= frames && window.iter().map(|r| r.bytes).sum::<usize>() <= bytes,
                "pool received {} frames, {} bytes in one second",
                window.len(),
                window.iter().map(|r| r.bytes).sum::<usize>()
            );
        }
        println!(
            "fleet limits {frames} frames/s, {bytes} B/s: pool observed {} of 12 frames, {} bytes",
            receipts.len(),
            receipts.iter().map(|r| r.bytes).sum::<usize>()
        );
    }
    let body = metrics(fleet).await;
    let denials = body
        .lines()
        .find(|line| line.starts_with("stratum_pool_traffic_denials_total{pool=\"witness\"} "))
        .unwrap();
    assert!(
        denials
            .split_whitespace()
            .last()
            .unwrap()
            .parse::<u64>()
            .unwrap()
            > 0
    );
    drop((a, b));
    sleep(Duration::from_millis(1500)).await;
    let mut survivor = miner(inlet_a).await;
    drop(coordinator);
    sleep(Duration::from_millis(400)).await;
    survivor
        .write_all(notification(999).as_bytes())
        .await
        .unwrap();
    let mut buffer = [0; 512];
    // EOF confirms that the last downstream request was processed or the route fenced.
    while let Ok(n) = survivor.read(&mut buffer).await {
        if n == 0 {
            break;
        }
    }
    assert!(receipts.lock().unwrap().iter().all(|r| r.difficulty != 999));
    pool_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn frame_budget_is_shared_between_live_relays() {
    timeout(Duration::from_secs(30), check_limits(8, 65536))
        .await
        .unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn byte_budget_is_shared_between_live_relays() {
    timeout(Duration::from_secs(30), check_limits(100, 300))
        .await
        .unwrap();
}
