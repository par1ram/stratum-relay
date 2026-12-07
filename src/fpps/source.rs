//! An authenticated producer seals an inclusive UTC date after draining its durable outbox.
use super::{DAY, Receipt, Store, Transaction, midnight};
use anyhow::{Result, ensure};
use bitcoin::hashes::{Hash, sha256};
use chrono::NaiveDate;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeSet;

pub(super) fn valid_id(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Batch {
    sequence: u64,
    #[serde(default)]
    shares: Vec<Receipt>,
    sealed_through: Option<NaiveDate>,
}
#[derive(Clone, Default, Deserialize, Serialize)]
pub(super) struct Position {
    pub sequence: u64,
    pub sealed_through: Option<NaiveDate>,
    digest: String,
    changed: usize,
}

impl Store {
    pub(super) fn configure_sources(&mut self, ids: BTreeSet<String>) -> Result<()> {
        if self.ledger.source_positions.is_empty() && !ids.is_empty() {
            self.commit(Transaction::Sources(ids))?;
        } else {
            ensure!(
                self.ledger.source_positions.keys().eq(ids.iter()),
                "source membership differs from recorded journal; restore the configured sources"
            );
        }
        Ok(())
    }

    pub(super) fn source_batch(&mut self, source: String, batch: Batch) -> Result<Value> {
        self.wal.ready()?;
        let previous = self
            .ledger
            .source_positions
            .get(&source)
            .ok_or_else(|| anyhow::anyhow!("unknown source"))?;
        let digest = sha256::Hash::hash(&serde_json::to_vec(&batch)?).to_string();
        let reply = |p: &Position| json!({"source":source,"sequence":p.sequence,"sealed_through":p.sealed_through,"changed":p.changed});
        if batch.sequence == previous.sequence {
            ensure!(
                digest == previous.digest,
                "sequence was committed with different content"
            );
            return Ok(reply(previous));
        }
        ensure!(
            Some(batch.sequence) == previous.sequence.checked_add(1),
            "out-of-order batch; last committed sequence {}",
            previous.sequence
        );
        ensure!(
            batch.shares.len() <= super::MAX_BATCH
                && (!batch.shares.is_empty() || batch.sealed_through.is_some()),
            "expected shares or a seal"
        );
        if let Some(seal) = batch.sealed_through {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_secs();
            ensure!(
                midnight(seal)? + DAY <= now && previous.sealed_through.is_none_or(|d| seal >= d),
                "invalid or regressing UTC seal"
            );
        }
        let prefix = format!("{source}/");
        let through = previous.sealed_through.map(midnight).transpose()?;
        for r in &batch.shares {
            ensure!(
                r.id.starts_with(&prefix) && r.id.len() > prefix.len(),
                "receipt ID must be prefixed with its source and slash"
            );
            if through.is_some_and(|t| r.submitted_at < t + DAY) {
                ensure!(
                    self.ledger.receipts.contains_key(&r.id),
                    "new share before sealed boundary"
                );
            }
        }
        let sealed_through = batch.sealed_through.or(previous.sealed_through);
        let rows = if batch.shares.is_empty() {
            vec![]
        } else {
            self.ledger.stage(batch.shares)?
        };
        let pos = Position {
            sequence: batch.sequence,
            sealed_through,
            digest,
            changed: rows.len(),
        };
        let result = reply(&pos);
        self.commit(Transaction::SourceBatch {
            source,
            position: pos,
            shares: rows,
        })?;
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_retry_seal_and_final_verdict_survive_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store.wal");
        let sources = BTreeSet::from(["relay".to_owned()]);
        let mut store = Store::open(&path, true).unwrap();
        store.configure_sources(sources.clone()).unwrap();
        let row = json!({"id":"relay/1","account":"a","pool":"p","submitted_at":1704067201,
                         "difficulty":"1","outcome":"unknown"});
        let first = json!({"sequence":1,"shares":[&row],"sealed_through":"2024-01-01"});
        let submit = |s: &mut Store, v: Value| {
            s.source_batch("relay".into(), serde_json::from_value(v).unwrap())
        };
        let reply = submit(&mut store, first.clone()).unwrap();
        drop(store);
        let mut store = Store::open(&path, false).unwrap();
        store.configure_sources(sources).unwrap();
        assert!(store.configure_sources(BTreeSet::new()).is_err());
        assert_eq!(submit(&mut store, first).unwrap(), reply);
        assert!(
            submit(
                &mut store,
                json!({"sequence":1,"sealed_through":"2024-01-01"})
            )
            .is_err()
        );
        assert!(submit(&mut store, json!({"sequence":3,"shares":[&row]})).is_err());
        let mut new = row.clone();
        new["id"] = json!("relay/2");
        assert!(submit(&mut store, json!({"sequence":2,"shares":[new]})).is_err());
        let mut final_row = row;
        final_row["outcome"] = json!("accepted");
        submit(&mut store, json!({"sequence":2,"shares":[final_row]})).unwrap();
        assert_eq!(store.ledger.unresolved, 0);
        assert_eq!(store.ledger.source_positions["relay"].sequence, 2);
    }
}
