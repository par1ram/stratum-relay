//! An independent journal beside the dedicated Core wallet fences the ledger owner
//! and remembers each transaction authorized for broadcast, including ambiguous sends.
use super::{Ledger, payout::Payment, wal::Wal, wallet::Wallet};
use anyhow::{Context, Result, ensure};
use bitcoin::hashes::{Hash, sha256};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Checkpoint {
    Owner(String),
    Send { order: String, txid: String },
}

pub(super) struct Anchor {
    wal: Wal,
    sent: BTreeMap<String, String>,
}

impl Anchor {
    pub fn open(wallet: &Wallet, chain: &str, ledger: &Ledger, initialize: bool) -> Result<Self> {
        let owner = ledger
            .owner
            .as_ref()
            .context("missing payout journal identity")?;
        let key = sha256::Hash::hash(format!("{chain}/{}", wallet.name).as_bytes());
        let path = wallet.datadir.join(format!("stratum-payout-{key}.wal"));
        let mut bound = None;
        let mut sent = BTreeMap::new();
        let mut wal = Wal::open(&path, initialize, |bytes| {
            match serde_json::from_slice(bytes)? {
                Checkpoint::Owner(id) => {
                    ensure!(
                        bound.replace(id).is_none(),
                        "multiple wallet owners in checkpoint"
                    );
                }
                Checkpoint::Send { order, txid } => {
                    ensure!(
                        bound.is_some() && sent.insert(order, txid).is_none(),
                        "invalid wallet checkpoint"
                    );
                }
            }
            Ok(())
        })?;
        match bound {
            Some(id) => ensure!(&id == owner, "wallet bound to another payout journal"),
            None => {
                ensure!(
                    initialize && ledger.payments.values().all(|p| p.txid.is_none()),
                    "missing wallet checkpoint for a used journal; restore the checkpoint"
                );
                wal.append(&serde_json::to_vec(&Checkpoint::Owner(owner.clone()))?)?;
            }
        }
        for (order, txid) in &sent {
            ensure!(
                ledger.payments.get(order).and_then(|p| p.txid.as_ref()) == Some(txid),
                "wallet checkpoint is ahead of or differs from payout journal; restore and reconcile"
            );
        }
        Ok(Self { wal, sent })
    }

    pub fn authorize(&mut self, payment: &Payment) -> Result<()> {
        self.wal.ready()?;
        let id = &payment.order.id;
        let txid = payment.txid.as_ref().context("missing signed txid")?;
        if let Some(previous) = self.sent.get(id) {
            ensure!(previous == txid, "different transaction already authorized");
        } else {
            self.wal.append(&serde_json::to_vec(&Checkpoint::Send {
                order: id.clone(),
                txid: txid.clone(),
            })?)?;
            self.sent.insert(id.clone(), txid.clone());
        }
        Ok(())
    }
}
