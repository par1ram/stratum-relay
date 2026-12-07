use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader, Write},
    path::Path,
    process::{Child, Command, Output, Stdio},
};
use tempfile::tempdir;

const DAY: &str = "2024-01-01";
const START: u64 = 1_704_067_200;

#[test]
fn interrupted_first_creation_recovers_only_a_valid_header_prefix() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("fpps.wal");
    let rows = json!([receipt("first", "bob", 0, "1", "accepted")]);
    for n in 1..8 {
        fs::write(&path, &b"SRFPPS01"[..n]).unwrap();
        assert_eq!(
            ok(&path, &["ingest"], Some(rows.clone())),
            json!({"changed":1})
        );
        assert_eq!(ok(&path, &["minutes", DAY], None)[0]["accepted"], 1);
    }
    fs::write(&path, b"XYZ").unwrap();
    fails(&path, &["ingest"], Some(rows), "unrecognized");
    assert_eq!(fs::read(path).unwrap(), b"XYZ");
}

#[test]
fn committed_cursor_resume_does_not_move_the_append_position() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("fpps.wal");
    let a = receipt("alpha", "user", 0, "1", "accepted");
    let b = receipt("beta", "user", 1, "2", "accepted");
    let c = receipt("gamma", "user", 2, "3", "accepted");
    let mut child = spawn(&path, &["session"]);
    {
        let mut input = child.stdin.take().unwrap();
        for req in [
            json!({"ingest":[&a]}),
            json!({"ingest":[&b]}),
            json!({"next":0}),
            json!({"ingest":[&c]}),
            json!({"ingest":[&b]}),
            json!({"next":3}),
        ] {
            writeln!(input, "{req}").unwrap();
        }
    }
    let res = child.wait_with_output().unwrap();
    assert!(
        res.status.success(),
        "{}",
        String::from_utf8_lossy(&res.stderr)
    );
    let replies: Vec<Value> = serde_json::Deserializer::from_slice(&res.stdout)
        .into_iter()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(replies[2], json!({"cursor":1,"transaction":{"shares":[a]}}));
    assert_eq!(replies[4], json!({"changed":0}));
    assert_eq!(replies[5], json!({"cursor":3,"transaction":null}));
    assert_eq!(
        ok(&path, &["next", "1"], None),
        json!({"cursor":2,"transaction":{"shares":[b]}})
    );
    assert_eq!(
        ok(&path, &["next", "2"], None),
        json!({"cursor":3,"transaction":{"shares":[c]}})
    );
    fails(&path, &["next", "4"], None, "cursor is beyond journal end");
}

fn spawn(path: &Path, args: &[&str]) -> Child {
    Command::new(env!("CARGO_BIN_EXE_stratum-relay"))
        .arg("fpps")
        .arg(path)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap()
}

fn invoke(path: &Path, args: &[&str], input: Option<Value>) -> Output {
    let mut child = spawn(path, args);
    if let Some(input) = input {
        let mut stdin = child.stdin.take().unwrap();
        let result = writeln!(stdin, "{input}");
        if let Err(e) = result {
            // A writer that loses the exclusive lock exits before reading stdin.
            assert_eq!(e.kind(), std::io::ErrorKind::BrokenPipe);
        }
    }
    child.wait_with_output().unwrap()
}

fn ok(path: &Path, args: &[&str], input: Option<Value>) -> Value {
    let output = invoke(path, args, input);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

fn fails(path: &Path, args: &[&str], input: Option<Value>, expected: &str) {
    let output = invoke(path, args, input);
    assert!(!output.status.success());
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(error.contains(expected), "{error}");
}

fn receipt(id: &str, user: &str, offset: u64, difficulty: &str, outcome: &str) -> Value {
    json!({"id":id, "account":user, "pool":"p", "submitted_at":START+offset,
           "difficulty":difficulty, "outcome":outcome})
}

fn policy() -> Value {
    let fees = [0, 0, 0, 100, 100, 100, 100, 400, 800, 900];
    let blocks: Vec<_> = fees.iter().enumerate().map(|(i,f)| {
        json!({"header_time":START+i as u64, "height":i+1, "subsidy_sats":1000, "fees_sats":f})
    }).collect();
    json!({"day":DAY, "pool_fee_bps":100,
           "epochs":[{"start":START, "network_difficulty":"10.0", "subsidy_sats":1000},
                     {"start":START+60, "network_difficulty":"20", "subsidy_sats":1000}],
           "blocks":blocks})
}

#[test]
fn restarts_retries_and_settlement_preserve_work_and_credit() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("fpps.wal");
    let unknown = receipt("s1", "alice", 59, "125e-2", "unknown");
    let mut accepted = unknown.clone();
    accepted["outcome"] = json!("accepted");
    accepted["difficulty"] = json!("1.250");
    let rows = json!([
        unknown,
        receipt("s2", "alice", 60, "2.5", "accepted"),
        receipt("s3", "bob", 1, "1", "accepted"),
        receipt("s4", "bob", 2, "100", "rejected"),
        receipt("tomorrow", "alice", 86_400, "1", "unknown")
    ]);
    assert_eq!(
        ok(&path, &["ingest"], Some(rows.clone())),
        json!({"changed":5})
    );
    let before = fs::metadata(&path).unwrap().len();
    assert_eq!(ok(&path, &["ingest"], Some(rows)), json!({"changed":0}));
    assert_eq!(fs::metadata(&path).unwrap().len(), before);
    fails(&path, &["settle"], Some(policy()), "unresolved");
    fails(&path, &["report", DAY], None, "no committed statement");

    let conflict = receipt("s3", "alice", 1, "1", "accepted");
    fails(
        &path,
        &["ingest"],
        Some(json!([
            accepted,
            receipt("discard", "bob", 0, "1", "accepted"),
            conflict
        ])),
        "different work",
    );
    assert_eq!(fs::metadata(&path).unwrap().len(), before);
    assert_eq!(
        ok(&path, &["ingest"], Some(json!([accepted, unknown]))),
        json!({"changed":1})
    );
    fails(
        &path,
        &["ingest"],
        Some(json!([receipt("s1", "alice", 59, "1.25", "rejected")])),
        "conflicting final result",
    );

    assert_eq!(
        ok(&path, &["minutes", DAY], None),
        json!([
            {"minute":START,"account":"alice","pool":"p","accepted":1,"difficulty":"1.25"},
            {"minute":START,"account":"bob","pool":"p","accepted":1,"difficulty":"1"},
            {"minute":START+60,"account":"alice","pool":"p","accepted":1,"difficulty":"2.5"}
        ])
    );
    // Alice earned 125 sats in each difficulty epoch. Bob earned 100 in the first.
    // The four retained blocks contribute 400 fee sats over 4000 subsidy sats.
    let expected = json!({"day":DAY,"rate_milli_percent":"110000","accounts":{
        "alice":{"base_sats":250,"transaction_fee_sats":25,"pool_fee_sats":3,"net_sats":272},
        "bob":{"base_sats":100,"transaction_fee_sats":10,"pool_fee_sats":1,"net_sats":109}
    }});
    assert_eq!(ok(&path, &["settle"], Some(policy())), expected);
    let closed_len = fs::metadata(&path).unwrap().len();
    let mut replay = policy();
    replay["epochs"][0]["network_difficulty"] = json!("100/10");
    replay["epochs"].as_array_mut().unwrap().reverse();
    replay["blocks"].as_array_mut().unwrap().reverse();
    assert_eq!(ok(&path, &["settle"], Some(replay)), expected);
    assert_eq!(
        ok(&path, &["ingest"], Some(json!([accepted]))),
        json!({"changed":0})
    );
    fails(
        &path,
        &["ingest"],
        Some(json!([receipt("late", "alice", 10, "1", "accepted")])),
        "already settled",
    );
    let mut changed_policy = policy();
    changed_policy["pool_fee_bps"] = json!(101);
    fails(&path, &["settle"], Some(changed_policy), "different policy");
    assert_eq!(ok(&path, &["report", DAY], None), expected);
    assert_eq!(fs::metadata(&path).unwrap().len(), closed_len);
}

#[test]
fn a_second_process_cannot_write_into_the_active_journal() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("fpps.wal");
    let mut owner = spawn(&path, &["ingest"]);
    let rows = json!([receipt("owned", "bob", 0, "1", "accepted")]);
    let mut stdin = owner.stdin.take().unwrap();
    writeln!(stdin, "{rows}").unwrap();
    stdin.flush().unwrap();
    let mut result = String::new();
    BufReader::new(owner.stdout.take().unwrap())
        .read_line(&mut result)
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&result).unwrap(),
        json!({"changed":1})
    );
    let other = json!([receipt("after", "bob", 10, "2", "accepted")]);
    fails(
        &path,
        &["ingest"],
        Some(other.clone()),
        "exclusive ownership",
    );
    // Simulate process loss with the acknowledged transaction on disk.
    owner.kill().unwrap();
    owner.wait().unwrap();
    drop(stdin);
    assert_eq!(ok(&path, &["ingest"], Some(rows)), json!({"changed":0}));
    assert_eq!(ok(&path, &["ingest"], Some(other)), json!({"changed":1}));
    assert_eq!(ok(&path, &["minutes", DAY], None)[0]["difficulty"], "3");
}

#[test]
fn torn_tail_replays_last_complete_batch_and_corrupted_record_fails_closed() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("fpps.wal");
    let first = json!([receipt("first", "bob", 0, "1", "accepted")]);
    let next = json!([
        receipt("second", "bob", 1, "2", "accepted"),
        receipt("third", "bob", 2, "4", "accepted")
    ]);
    ok(&path, &["ingest"], Some(first));
    let prefix = fs::read(&path).unwrap();
    ok(&path, &["ingest"], Some(next.clone()));
    let all = fs::read(&path).unwrap();
    for boundary in [prefix.len() + 1, all.len() - 1] {
        fs::write(&path, &all[..boundary]).unwrap();
        let rows = ok(&path, &["minutes", DAY], None);
        assert_eq!(rows[0]["accepted"], 1);
        assert_eq!(rows[0]["difficulty"], "1");
        assert_eq!(fs::read(&path).unwrap(), prefix);
    }
    assert_eq!(ok(&path, &["ingest"], Some(next)), json!({"changed":2}));
    assert_eq!(ok(&path, &["minutes", DAY], None)[0]["difficulty"], "7");
    let mut damaged = fs::read(&path).unwrap();
    let i = damaged.windows(5).position(|w| w == b"first").unwrap();
    damaged[i] ^= 1;
    fs::write(&path, &damaged).unwrap();
    fails(&path, &["minutes", DAY], None, "checksum");
    assert_eq!(fs::read(&path).unwrap(), damaged);
}
