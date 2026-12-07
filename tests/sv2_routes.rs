//! Two independent relay processes; fixtures encode the specification's
//! LE message layouts separately from the translator's typed Rust messages.
use std::{
    net::{SocketAddr, TcpListener as Reservation},
    path::Path,
    process::{Child, Command},
    time::Duration,
};

use futures_util::{SinkExt, StreamExt};
use key_utils::{Secp256k1PublicKey, Secp256k1SecretKey};
use serde_json::{Value, json};
use stratum_relay::{
    control, rpc,
    sv2_transport::{self, Connection, Frame},
};
use tempfile::tempdir;
use tokio::{
    net::{TcpListener, TcpStream},
    time::{sleep, timeout},
};
use tokio_util::codec::{Framed, LinesCodec};

const WAIT: Duration = Duration::from_secs(5);
const CH: u16 = 0x8000;
const POOL_SECRET: [u8; 32] = [7; 32];
const CID: u32 = 39;
const GROUP: u32 = 90;
const JOB: u32 = 186;
const TIME: u32 = 0x66334455;

fn words(values: &[u32]) -> Vec<u8> {
    values.iter().flat_map(|x| x.to_le_bytes()).collect()
}
fn f(msg_type: u8, extension_type: u16, payload: Vec<u8>) -> Frame {
    Frame {
        extension_type,
        msg_type,
        payload,
    }
}
fn ack(last: u32, count: u32) -> Frame {
    let mut p = words(&[CID, last, count]);
    p.extend(u64::from(count).to_le_bytes());
    f(0x1c, CH, p)
}
fn setup() -> Frame {
    let mut p = vec![0, 2, 0, 2, 0, 1, 0, 0, 0, 1, b'p', 0x66, 0x86];
    p.extend_from_slice(&[0; 4]);
    f(0, 0, p)
}
fn start_hash() -> Frame {
    let mut p = words(&[GROUP, JOB]);
    p.extend(0u8..32);
    p.extend(words(&[TIME, 0x1d00ffff]));
    f(0x20, CH, p)
}
struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct Node {
    process: Process,
    blocked: Option<Reservation>,
    ctrl: SocketAddr,
    v1: SocketAddr,
    v2: SocketAddr,
}
impl Node {
    async fn start(dir: &Path, file: &str, pool: SocketAddr, legacy: Option<SocketAddr>) -> Self {
        let sockets = (0..3)
            .map(|_| Reservation::bind("127.0.0.1:0").unwrap())
            .collect::<Vec<_>>();
        let addr = |i: usize| sockets[i].local_addr().unwrap();
        let (ctrl, v1, v2) = (addr(0), addr(1), addr(2));
        let secret = Secp256k1SecretKey(secp256k1::SecretKey::from_slice(&POOL_SECRET).unwrap());
        let pool_key = Secp256k1PublicKey::from(secret);
        let blocked = legacy
            .is_none()
            .then(|| Reservation::bind("127.0.0.1:0").unwrap());
        let initial = if legacy.is_some() { "legacy" } else { "full" };
        let native_initial = if blocked.is_some() { "full" } else { "pool" };
        let full_pool=blocked.as_ref().map(|l|{
            l.set_nonblocking(true).unwrap();
            format!("\n[[pools]]\nname='full'\naddress='{}'\nsv2_authority='{pool_key}'\ntarget_hps=0\n",l.local_addr().unwrap())
        }).unwrap_or_default();
        let legacy = legacy
            .map(|addr| {
                format!("\n[[pools]]\nname=\"legacy\"\naddress=\"{addr}\"\ntarget_hps=2e14\n")
            })
            .unwrap_or_default();
        let path = dir.join(file);
        std::fs::write(
            &path,
            format!(
                r#"
control="{ctrl}"
sv2_secret_file="authority.key"
sv2_nominal_hps=2e14
io_timeout_ms=750
sv2_share_ack_secs=5
max_sessions=1
[[inlets]]
session_ceiling_hps = 200000000000000
name="asic"
listen="{v1}"
initial_pool="{initial}"
[[inlets]]
session_ceiling_hps = 200000000000000
name="native"
protocol="v2"
listen="{v2}"
initial_pool="{native_initial}"
[[pools]]
name="pool"
address="{pool}"
sv2_authority="{pool_key}"
{legacy}
{full_pool}
"#
            ),
        )
        .unwrap();
        drop(sockets);
        let process = Process(
            Command::new(env!("CARGO_BIN_EXE_stratum-relay"))
                .arg("relay")
                .arg(path)
                .env("RUST_LOG", "warn")
                .spawn()
                .unwrap(),
        );
        let mut client = control::client(ctrl).unwrap();
        timeout(WAIT, async {
            while client.snapshot(rpc::Empty {}).await.is_err() {
                sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .unwrap();
        Self {
            blocked,
            process,
            ctrl,
            v1,
            v2,
        }
    }
    async fn telemetry(&self) -> rpc::Telemetry {
        control::client(self.ctrl)
            .unwrap()
            .snapshot(rpc::Empty {})
            .await
            .unwrap()
            .into_inner()
    }
}

async fn pool_session(socket: TcpStream) {
    let mut up = sv2_transport::accept(socket, &POOL_SECRET, 1 << 20, WAIT)
        .await
        .unwrap();
    let setup_frame = up.reader.read().await.unwrap();
    assert_eq!((setup_frame.msg_type, setup_frame.extension_type), (0, 0));
    let native = setup_frame == setup();
    up.writer
        .send(&f(1, 0, vec![2, 0, 0, 0, 0, 0]))
        .await
        .unwrap();
    let mut open = up.reader.read().await.unwrap();
    let mut data = open.payload[..4].to_vec();
    data.extend(words(&[CID]));
    let mut target = [0; 32];
    target[26] = 0xff;
    target[27] = 0xff;
    data.extend(target);
    if native {
        assert_eq!(open.msg_type, 0x10);
        data.push(0);
        data.extend(words(&[GROUP]));
        up.writer.send(&f(0x11, 0, data)).await.unwrap();
        let mut p = words(&[CID, JOB]);
        p.push(0);
        p.extend(words(&[0x20000000]));
        p.extend([0x42; 32]);
        up.writer.send(&f(0x15, CH, p)).await.unwrap();
        let mut prev = start_hash();
        prev.payload[..4].copy_from_slice(&CID.to_le_bytes());
        up.writer.send(&prev).await.unwrap();
        for seq in 0..4 {
            let sub = up.reader.read().await.unwrap();
            assert_eq!(
                sub,
                f(
                    0x1a,
                    CH,
                    words(&[CID, seq, JOB, 0x1234 + seq, TIME, 0x20000000])
                )
            );
        }
        up.writer.send(&ack(2, 2)).await.unwrap();
        let mut error = words(&[CID, 1]);
        error.extend([3, b'b', b'a', b'd']);
        up.writer.send(&f(0x1d, CH, error)).await.unwrap();
        // The channel's fourth submission has no reply before disconnect.
        let _ = up.reader.read().await;
    } else {
        assert_eq!(setup_frame.payload[5], 4);
        assert_eq!(open.msg_type, 0x13);
        let request: mining_sv2::OpenExtendedMiningChannel =
            binary_sv2::from_bytes(&mut open.payload).unwrap();
        assert_eq!(request.user_identity.as_bytes(), b"account.asic");
        assert_eq!(request.nominal_hash_rate, 2e14_f32);
        assert_eq!(request.min_extranonce_size, 4);
        data.extend([6, 0, 2, 0xaa, 0xbb]);
        data.extend(words(&[GROUP]));
        up.writer.send(&f(0x14, 0, data)).await.unwrap();
        let mut regroup = words(&[GROUP]);
        regroup.extend([1, 0]);
        regroup.extend(words(&[CID + 1]));
        up.writer.send(&f(0x25, 0, regroup)).await.unwrap();
        let mut job = words(&[GROUP, JOB]);
        job.push(0);
        job.extend(words(&[0x20000000]));
        job.extend([1, 1]);
        job.extend(32u8..64);
        job.extend([2, 0, 1, 2, 1, 0, 3]);
        up.writer.send(&f(0x1f, CH, job)).await.unwrap();
        // This change is for jobs received *after* the message. The saved
        // future job must retain the original prefix when activated.
        let mut prefix = words(&[CID]);
        prefix.extend([1, 0xcc]);
        up.writer.send(&f(0x19, CH, prefix)).await.unwrap();
        up.writer.send(&start_hash()).await.unwrap();
        for seq in 0..3 {
            let sub = up.reader.read().await.unwrap();
            let mut expected = words(&[CID, seq, JOB, 0x1234 + seq, TIME, 0x20002000]);
            expected.extend([6, 0, 0, 0x11, 0x22, 0x33, 0x44]);
            assert_eq!(sub, f(0x1b, CH, expected));
        }
        // A later rejection identifies the middle share in a batched ACK.
        sleep(Duration::from_millis(1150)).await;
        up.writer.send(&ack(2, 2)).await.unwrap();
        let mut e = words(&[CID, 1]);
        e.extend([3, b'b', b'a', b'd']);
        up.writer.send(&f(0x1d, CH, e)).await.unwrap();
        let sub = up.reader.read().await.unwrap();
        assert_eq!(sub.msg_type, 0x1b);
        up.writer.send(&ack(3, 1)).await.unwrap();
    }
}

async fn v1_read(w: &mut Framed<TcpStream, LinesCodec>) -> Value {
    serde_json::from_str(&w.next().await.unwrap().unwrap()).unwrap()
}
async fn v1_send(w: &mut Framed<TcpStream, LinesCodec>, id: i32, method: &str, params: Value) {
    w.send(json!({"id":id,"method":method,"params":params}).to_string())
        .await
        .unwrap()
}
async fn read(c: &mut Connection) -> Frame {
    c.reader.read().await.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn native_and_translated_mining_on_independent_relay_processes() {
    timeout(Duration::from_secs(20), async {
        let dir = tempdir().unwrap();
        let public = stratum_relay::keygen(&dir.path().join("authority.key"))
            .unwrap()
            .parse::<Secp256k1PublicKey>()
            .unwrap();
        let pool = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = pool.local_addr().unwrap();
        let servers = tokio::spawn(async move {
            let a = tokio::spawn(pool_session(pool.accept().await.unwrap().0));
            let b = tokio::spawn(pool_session(pool.accept().await.unwrap().0));
            a.await.unwrap();
            b.await.unwrap();
        });
        let mut a = Node::start(dir.path(), "a.toml", address, None).await;
        let b = Node::start(dir.path(), "b.toml", address, None).await;

        let mut native = sv2_transport::connect(
            TcpStream::connect(a.v2).await.unwrap(),
            &public.into_bytes(),
            1 << 20,
            WAIT,
        )
        .await
        .unwrap();
        native.writer.send(&setup()).await.unwrap();
        assert_eq!(read(&mut native).await.msg_type, 1);
        let mut open = words(&[9]);
        open.extend([1, b'n']);
        open.extend(200e12_f32.to_le_bytes());
        open.extend([0xff; 32]);
        native.writer.send(&f(0x10, 0, open)).await.unwrap();
        assert_eq!(read(&mut native).await.msg_type, 0x11);
        assert_eq!(read(&mut native).await.msg_type, 0x15);
        assert_eq!(read(&mut native).await.msg_type, 0x20);
        for seq in 0..4 {
            native
                .writer
                .send(&f(
                    0x1a,
                    CH,
                    words(&[CID, seq, JOB, 0x1234 + seq, TIME, 0x20000000]),
                ))
                .await
                .unwrap();
        }
        assert_eq!(read(&mut native).await, ack(2, 2));
        assert_eq!(read(&mut native).await.msg_type, 0x1d);

        let mut asic = Framed::new(TcpStream::connect(b.v1).await.unwrap(), LinesCodec::new());
        v1_send(
            &mut asic,
            1,
            "mining.configure",
            json!([["version-rolling"],{"version-rolling.mask":"0000e000"}]),
        )
        .await;
        assert_eq!(
            v1_read(&mut asic).await["result"]["version-rolling.mask"],
            "0000e000"
        );
        v1_send(&mut asic, 2, "mining.subscribe", json!([])).await;
        assert_eq!(v1_read(&mut asic).await["result"][2], 4);
        v1_send(
            &mut asic,
            3,
            "mining.authorize",
            json!(["account.asic", "x"]),
        )
        .await;
        assert_eq!(v1_read(&mut asic).await["result"], true);
        assert_eq!(v1_read(&mut asic).await["params"], json!([1.0]));
        let job = v1_read(&mut asic).await;
        let id = &job["params"][0];
        let expected_prev = "03020100070605040b0a09080f0e0d0c13121110171615141b1a19181f1e1d1c";
        assert_eq!(
            job["params"],
            json!([
                id,
                expected_prev,
                "0102aabb0000",
                "03",
                [hex::encode((32u8..64).collect::<Vec<_>>())],
                "20000000",
                "1d00ffff",
                "66334455",
                true
            ])
        );
        for seq in 0..3 {
            v1_send(
                &mut asic,
                100 + seq,
                "mining.submit",
                json!([
                    "account.asic",
                    id,
                    "11223344",
                    "66334455",
                    format!("{:08x}", 0x1234 + seq),
                    "00002000"
                ]),
            )
            .await;
        }
        let mut replies = vec![];
        for _ in 0..3 {
            replies.push(v1_read(&mut asic).await);
        }
        replies.sort_by_key(|r| r["id"].as_i64());
        assert_eq!(
            replies
                .iter()
                .map(|r| r["id"].as_i64().unwrap())
                .collect::<Vec<_>>(),
            [100, 101, 102]
        );
        assert_eq!(replies[0]["result"], true);
        assert_eq!(replies[1]["error"][0], 23);
        assert_eq!(replies[2]["result"], true);
        let va = a.telemetry().await;
        let vb = b.telemetry().await;
        assert_eq!((va.sessions.len(), vb.sessions.len()), (1, 1));
        assert_eq!(
            (
                &*va.sessions[0].protocol,
                va.sessions[0].accepted,
                va.sessions[0].rejected
            ),
            ("v2", 2, 1)
        );
        assert_eq!(va.pools[0].unresolved_submits, 0);
        assert_eq!(
            (
                &*vb.sessions[0].protocol,
                vb.sessions[0].accepted,
                vb.sessions[0].rejected
            ),
            ("v1", 2, 1)
        );
        assert_eq!(vb.pools[0].protocol, "v2");
        // The native and translated sessions both tried a target with zero
        // headroom first. Neither TCP nor Noise may reach that endpoint.
        for (node, view) in [(&a, &va), (&b, &vb)] {
            let full = view.pools.iter().find(|p| p.name == "full").unwrap();
            assert!(full.admission.as_ref().unwrap().denied_routes > 0);
            assert_eq!(full.tcp_dial_attempts, 0);
            assert_eq!(
                node.blocked.as_ref().unwrap().accept().unwrap_err().kind(),
                std::io::ErrorKind::WouldBlock
            );
        }
        // Killing the first process leaves the second process's existing TCP
        // connection, channel, and in-flight job usable.
        drop(native);
        loop {
            let view = a.telemetry().await;
            if view.sessions.is_empty() {
                assert_eq!(view.pools[0].unresolved_submits, 1);
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
        a.process.0.kill().unwrap();
        a.process.0.wait().unwrap();
        v1_send(
            &mut asic,
            103,
            "mining.submit",
            json!([
                "account.asic",
                id,
                "11223344",
                "66334455",
                "00001237",
                "00002000"
            ]),
        )
        .await;
        assert_eq!(
            v1_read(&mut asic).await,
            json!({"id":103,"result":true,"error":null})
        );
        servers.await.unwrap();
    })
    .await
    .expect("SV2 two-node test deadline");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_v1_asic_moves_from_plain_pool_to_fixed_version_sv2_pool() {
    timeout(Duration::from_secs(12), async {
        let legacy = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let legacy_addr = legacy.local_addr().unwrap();
        let plaintext = tokio::spawn(async move {
            let mut wire = Framed::new(legacy.accept().await.unwrap().0, LinesCodec::new());
            let sub = v1_read(&mut wire).await;
            wire.send(json!({"id":sub["id"],"result":[[],"ab",4],"error":null}).to_string()).await.unwrap();
            let auth = v1_read(&mut wire).await;
            wire.send(json!({"id":auth["id"],"result":true,"error":null}).to_string()).await.unwrap();
            wire.send(json!({"id":null,"method":"mining.notify","params":["before","00".repeat(32),"01","ff",[],"20000000","1d00ffff","66334455",true]}).to_string()).await.unwrap();
            let _ = wire.next().await;
        });
        let pool = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pool_addr = pool.local_addr().unwrap();
        let encrypted = tokio::spawn(async move {
            let mut first=sv2_transport::accept(pool.accept().await.unwrap().0,&POOL_SECRET,1<<20,WAIT).await.unwrap();
            let preferred=read(&mut first).await;
            assert_eq!(preferred.payload[5],4);
            let mut decline=words(&[4]); decline.push(17); decline.extend(b"unsupported-flags");
            first.writer.send(&f(2,0,decline)).await.unwrap();
            drop(first);
            let mut up=sv2_transport::accept(pool.accept().await.unwrap().0,&POOL_SECRET,1<<20,WAIT).await.unwrap();
            assert_eq!(read(&mut up).await.payload[5],0);
            up.writer.send(&f(1,0,vec![2,0,1,0,0,0])).await.unwrap();
            let open=read(&mut up).await;
            assert_eq!(open.msg_type,0x13);
            let mut allocation=open.payload[..4].to_vec();
            allocation.extend(words(&[CID])); allocation.extend([0xff;32]); allocation.extend([4,0,1,0xcd]); allocation.extend(words(&[GROUP]));
            up.writer.send(&f(0x14,0,allocation)).await.unwrap();
            let mut data=words(&[CID,JOB]); data.push(0); data.extend(words(&[0x20000000]));
            data.extend([0,0,1,0,0x11,1,0,0x22]);
            up.writer.send(&f(0x1f,CH,data)).await.unwrap();
            up.writer.send(&start_hash()).await.unwrap();
            let sub=read(&mut up).await;
            let mut expected=words(&[CID,0,JOB,0xff,TIME,0x20000000]); expected.extend([4,1,2,3,4]);
            assert_eq!(sub,f(0x1b,CH,expected)); up.writer.send(&ack(0,1)).await.unwrap();
            let _ = up.reader.read().await;
        });
        let dir=tempdir().unwrap();
        stratum_relay::keygen(&dir.path().join("authority.key")).unwrap();
        let node=Node::start(dir.path(),"mixed.toml",pool_addr,Some(legacy_addr)).await;
        let mut asic=Framed::new(TcpStream::connect(node.v1).await.unwrap(),LinesCodec::new());
        v1_send(&mut asic,1,"mining.subscribe",json!([])).await;
        assert_eq!(v1_read(&mut asic).await["result"][2],4);
        v1_send(&mut asic,2,"mining.authorize",json!(["account.asic","x"])).await;
        assert_eq!(v1_read(&mut asic).await["result"],true);
        let old=v1_read(&mut asic).await["params"][0].clone();
        let view=node.telemetry().await;
        let s=&view.sessions[0];
        let result=control::client(node.ctrl).unwrap().r#move(rpc::MoveCommand{session_id:s.id,expected_epoch:s.epoch,pool:"pool".into()}).await.unwrap().into_inner();
        assert_eq!(result.outcome,"queued");
        let job=loop { let m=v1_read(&mut asic).await; if m["method"]=="mining.notify" { break m; } };
        assert_ne!(job["params"][0],old);
        assert_eq!(job["params"][2],"11cd");
        v1_send(&mut asic,3,"mining.submit",json!(["account.asic",old,"01020304","66334455","000000ff"])).await;
        assert_eq!(v1_read(&mut asic).await["error"][0],21);
        v1_send(&mut asic,4,"mining.submit",json!(["account.asic",job["params"][0],"01020304","66334455","000000ff"])).await;
        assert_eq!(v1_read(&mut asic).await["result"],true);
        assert_eq!(node.telemetry().await.sessions[0].pool,"pool");
        drop(asic);
        plaintext.await.unwrap(); encrypted.await.unwrap();
    }).await.expect("V1 to V2 migration deadline");
}
