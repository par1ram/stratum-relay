//! Research ledger for trusted, attributed Bitcoin share evidence and daily FPPS credits.
mod anchor;
mod http;
mod payout;
pub mod pricing;
mod source;
mod ui;
mod wal;
mod wallet;
pub use http::serve as serve_http;

use anyhow::{Context, Result, bail, ensure};
use bigdecimal::BigDecimal;
use chrono::NaiveDate;
use pricing::{Earnings, NetworkBlock, WorkEpoch, canonical_difficulty, day_rate};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::io::Write;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};
use wal::Wal;

const DAY: u64 = 86_400;
const MAX_BATCH: usize = 8192;

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Outcome {
    Unknown,
    Accepted,
    Rejected,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    id: String,
    account: String,
    pool: String,
    submitted_at: u64,
    difficulty: String,
    outcome: Outcome,
}

impl Receipt {
    fn validate(&mut self) -> Result<()> {
        for s in [&self.id, &self.account, &self.pool] {
            ensure!(
                !s.is_empty()
                    && s.len() <= 160
                    && s.trim() == s
                    && !s.chars().any(char::is_control),
                "invalid receipt identifier"
            );
        }
        ensure!(
            self.submitted_at < 253_402_300_800,
            "expected Unix seconds before year 10000"
        );
        self.difficulty = canonical_difficulty(&self.difficulty)?;
        Ok(())
    }

    fn same_work(&self, other: &Self) -> bool {
        self.account == other.account
            && self.pool == other.pool
            && self.submitted_at == other.submitted_at
            && self.difficulty == other.difficulty
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Epoch {
    start: u64,
    network_difficulty: String,
    subsidy_sats: u64,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Block {
    header_time: u64,
    height: u64,
    subsidy_sats: u64,
    fees_sats: u64,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Policy {
    day: NaiveDate,
    pool_fee_bps: u16,
    epochs: Vec<Epoch>,
    blocks: Vec<Block>,
}

fn midnight(day: NaiveDate) -> Result<u64> {
    u64::try_from(day.and_hms_opt(0, 0, 0).unwrap().and_utc().timestamp())
        .context("date before Unix epoch")
}

impl Policy {
    fn normalize(&mut self) -> Result<()> {
        let start = midnight(self.day)?;
        let range = start..start + DAY;
        ensure!(self.pool_fee_bps <= 10_000, "invalid pool fee");
        self.epochs.sort_unstable_by_key(|e| e.start);
        ensure!(
            self.epochs.first().is_some_and(|e| e.start == start),
            "first pricing epoch must start at UTC midnight"
        );
        ensure!(
            self.epochs
                .windows(2)
                .all(|pair| pair[0].start < pair[1].start),
            "duplicate epoch start"
        );
        for e in &mut self.epochs {
            ensure!(range.contains(&e.start), "epoch outside day");
            e.network_difficulty = pricing::canonical_network_difficulty(&e.network_difficulty)?;
        }
        self.blocks.sort_unstable_by_key(|b| b.height);
        ensure!(
            self.blocks.iter().all(|b| range.contains(&b.header_time)),
            "block header time outside UTC day"
        );
        Ok(())
    }
}

#[derive(Serialize, Deserialize, Eq, PartialEq)]
struct Statement {
    day: NaiveDate,
    rate_milli_percent: String,
    accounts: BTreeMap<String, Earnings>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Transaction {
    Owner(String),
    Shares(Vec<Receipt>),
    Sources(std::collections::BTreeSet<String>),
    SourceBatch {
        source: String,
        position: source::Position,
        shares: Vec<Receipt>,
    },
    Payment(payout::Payment),
    Close {
        policy: Policy,
        statement: Statement,
    },
}

#[derive(Default)]
struct Ledger {
    owner: Option<String>,
    receipts: HashMap<String, Receipt>,
    closed: BTreeMap<NaiveDate, (Policy, Statement)>,
    payments: BTreeMap<String, payout::Payment>,
    balances: BTreeMap<String, payout::Balance>,
    unresolved: u64,
    review: u64,
    source_positions: BTreeMap<String, source::Position>,
}

impl Ledger {
    // All checks complete before any write. Reordered or repeated evidence can advance
    // unknown to a verdict, but cannot undo or replace a terminal verdict.
    fn stage(&self, receipts: Vec<Receipt>) -> Result<Vec<Receipt>> {
        ensure!(
            !receipts.is_empty() && receipts.len() <= MAX_BATCH,
            "expected 1..8192 receipts per batch"
        );
        let mut staged = BTreeMap::<String, Receipt>::new();
        for mut r in receipts {
            r.validate()?;
            if let Some(old) = staged.get(&r.id).or_else(|| self.receipts.get(&r.id)) {
                ensure!(
                    r.same_work(old),
                    "event ID reused for different work: {}",
                    r.id
                );
                if old.outcome == r.outcome || r.outcome == Outcome::Unknown {
                    continue;
                }
                ensure!(
                    old.outcome == Outcome::Unknown,
                    "conflicting final result: {}",
                    r.id
                );
            }
            let day = chrono::DateTime::from_timestamp(r.submitted_at as i64, 0)
                .unwrap()
                .date_naive();
            ensure!(!self.closed.contains_key(&day), "day {day} already settled");
            staged.insert(r.id.clone(), r);
        }
        Ok(staged.into_values().collect())
    }

    fn calculate(&self, policy: &Policy) -> Result<Statement> {
        let start = midnight(policy.day)?;
        let blocks: Vec<_> = policy
            .blocks
            .iter()
            .map(|b| NetworkBlock {
                height: b.height,
                fees_sats: b.fees_sats,
                subsidy_sats: b.subsidy_sats,
            })
            .collect();
        let rate = day_rate(&blocks)?;
        let mut work = BTreeMap::<&str, BTreeMap<usize, BigDecimal>>::new();
        for r in self
            .receipts
            .values()
            .filter(|r| r.submitted_at / DAY == start / DAY)
        {
            match r.outcome {
                Outcome::Unknown => bail!("unresolved share {}; reconcile before settling", r.id),
                Outcome::Rejected => continue,
                Outcome::Accepted => {
                    let i = policy.epochs.partition_point(|e| e.start <= r.submitted_at) - 1;
                    *work.entry(&r.account).or_default().entry(i).or_default() +=
                        r.difficulty.parse::<BigDecimal>()?;
                }
            }
        }
        let mut accounts = BTreeMap::new();
        for (account, totals) in work {
            let epochs: Vec<_> = totals
                .into_iter()
                .map(|(i, d)| WorkEpoch {
                    accepted_difficulty: d.normalized().to_plain_string(),
                    network_difficulty: policy.epochs[i].network_difficulty.clone(),
                    subsidy_sats: policy.epochs[i].subsidy_sats,
                })
                .collect();
            accounts.insert(
                account.to_owned(),
                rate.earnings(&epochs, policy.pool_fee_bps)?,
            );
        }
        Ok(Statement {
            day: policy.day,
            rate_milli_percent: rate.milli_percent(),
            accounts,
        })
    }

    fn apply(&mut self, tx: Transaction) {
        match tx {
            Transaction::Owner(id) => self.owner = Some(id),
            Transaction::Sources(ids) => {
                self.source_positions =
                    ids.into_iter().map(|id| (id, Default::default())).collect();
            }
            Transaction::SourceBatch {
                source,
                position,
                shares,
            } => {
                self.apply(Transaction::Shares(shares));
                self.source_positions.insert(source, position);
            }
            Transaction::Shares(rows) => {
                for r in rows {
                    if r.outcome == Outcome::Unknown {
                        self.unresolved += 1;
                    }
                    if self
                        .receipts
                        .get(&r.id)
                        .is_some_and(|old| old.outcome == Outcome::Unknown)
                    {
                        self.unresolved -= 1;
                    }
                    self.receipts.insert(r.id.clone(), r);
                }
            }
            Transaction::Close { policy, statement } => {
                for (account, earnings) in &statement.accounts {
                    self.balances.entry(account.clone()).or_default().earned +=
                        u128::from(earnings.net_sats);
                }
                self.closed.insert(policy.day, (policy, statement));
            }
            Transaction::Payment(p) => {
                self.record_payment(p);
            }
        }
    }

    fn minutes(&self, day: NaiveDate) -> Result<Vec<Minute<'_>>> {
        let key = midnight(day)? / DAY;
        let mut values = BTreeMap::new();
        for r in self
            .receipts
            .values()
            .filter(|r| r.submitted_at / DAY == key && r.outcome == Outcome::Accepted)
        {
            let k = (
                r.submitted_at / 60 * 60,
                r.account.as_str(),
                r.pool.as_str(),
            );
            let (n, d) = values.entry(k).or_insert((0u64, BigDecimal::default()));
            *n += 1;
            *d += r.difficulty.parse::<BigDecimal>()?;
        }
        Ok(values
            .into_iter()
            .map(|((minute, account, pool), (accepted, work))| Minute {
                minute,
                account,
                pool,
                accepted,
                difficulty: work.normalized().to_plain_string(),
            })
            .collect())
    }
}

#[derive(Serialize)]
struct Minute<'a> {
    minute: u64,
    account: &'a str,
    pool: &'a str,
    accepted: u64,
    difficulty: String,
}

struct Store {
    wal: Wal,
    ledger: Ledger,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Request {
    Ingest(Vec<Receipt>),
    Next(usize),
    Minutes(NaiveDate),
    Settle(Policy),
    Report(NaiveDate),
}

impl Store {
    fn open(path: &Path, create: bool) -> Result<Self> {
        let mut ledger = Ledger::default();
        let wal = Wal::open(path, create, |bytes| {
            let tx = serde_json::from_slice(bytes)?;
            ledger.apply(tx);
            Ok(())
        })?;
        Ok(Self { wal, ledger })
    }

    fn commit(&mut self, tx: Transaction) -> Result<()> {
        self.wal.append(&serde_json::to_vec(&tx)?)?;
        self.ledger.apply(tx);
        Ok(())
    }

    fn ingest(&mut self, rows: Vec<Receipt>) -> Result<usize> {
        self.wal.ready()?;
        ensure!(
            self.ledger.source_positions.is_empty(),
            "journal requires sequenced source batches"
        );
        let changes = self.ledger.stage(rows)?;
        let count = changes.len();
        if count > 0 {
            self.commit(Transaction::Shares(changes))?;
        }
        Ok(count)
    }

    fn settle(&mut self, mut policy: Policy) -> Result<&Statement> {
        self.wal.ready()?;
        policy.normalize()?;
        let day = policy.day;
        ensure!(
            midnight(day)? + DAY <= SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs(),
            "UTC day is still open"
        );
        if let Some((old, _)) = self.ledger.closed.get(&day) {
            ensure!(old == &policy, "day already settled with different policy");
        } else {
            ensure!(
                self.ledger
                    .source_positions
                    .values()
                    .all(|p| p.sealed_through.is_some_and(|d| d >= day)),
                "day still awaiting source seals"
            );
            let statement = self.ledger.calculate(&policy)?;
            self.commit(Transaction::Close { policy, statement })?;
        }
        Ok(&self.ledger.closed[&day].1)
    }

    fn respond(&mut self, req: Request, out: &mut impl Write) -> Result<()> {
        match req {
            Request::Ingest(rows) => {
                output(out, &serde_json::json!({"changed": self.ingest(rows)?}))
            }
            Request::Settle(policy) => output(out, self.settle(policy)?),
            Request::Report(day) => output(
                out,
                &self
                    .ledger
                    .closed
                    .get(&day)
                    .context("day has no committed statement")?
                    .1,
            ),
            Request::Minutes(day) => output(out, &self.ledger.minutes(day)?),
            Request::Next(after) => {
                let bytes = self.wal.next(after)?;
                let cursor = after + usize::from(bytes.is_some());
                let tx: Option<Transaction> =
                    bytes.as_deref().map(serde_json::from_slice).transpose()?;
                let exported = match tx {
                    Some(Transaction::Payment(p)) => serde_json::json!({"payment":p.public()}),
                    other => serde_json::to_value(other)?,
                };
                output(
                    out,
                    &serde_json::json!({"cursor":cursor,"transaction":exported}),
                )
            }
        }
    }
}

fn output(writer: &mut impl Write, value: &impl Serialize) -> Result<()> {
    serde_json::to_writer(&mut *writer, value)?;
    writer.write_all(b"\n")?;
    writer.flush()?;
    Ok(())
}

pub fn run(path: &Path, args: &[String]) -> Result<()> {
    use std::io::{Read, stdin, stdout};
    let mut out = stdout().lock();
    match args {
        [cmd] if cmd == "ingest" || cmd == "session" => {
            let mut store = Store::open(path, true)?;
            let mut input = stdin().lock();
            let mut line = Vec::new();
            while wal::read_line(&mut input, &mut line)? {
                let request = if cmd == "ingest" {
                    Request::Ingest(
                        serde_json::from_slice(&line)
                            .context("expected a JSON array of receipts per line")?,
                    )
                } else {
                    serde_json::from_slice(&line).context("invalid FPPS session request")?
                };
                store.respond(request, &mut out)?;
            }
        }
        [cmd] if cmd == "settle" => {
            let mut store = Store::open(path, false)?;
            let mut bytes = Vec::new();
            stdin()
                .lock()
                .take(wal::MAX_FRAME as u64 + 1)
                .read_to_end(&mut bytes)?;
            ensure!(bytes.len() <= wal::MAX_FRAME, "policy exceeds frame limit");
            store.respond(Request::Settle(serde_json::from_slice(&bytes)?), &mut out)?;
        }
        [cmd, arg] if matches!(cmd.as_str(), "minutes" | "report" | "next") => {
            let req = match cmd.as_str() {
                "report" => Request::Report(arg.parse()?),
                "minutes" => Request::Minutes(arg.parse()?),
                _ => Request::Next(arg.parse()?),
            };
            Store::open(path, false)?.respond(req, &mut out)?;
        }
        _ => bail!(
            "expected session, ingest, settle, next CURSOR, report YYYY-MM-DD or minutes YYYY-MM-DD"
        ),
    }
    Ok(())
}
