//! Durable payout orders. Funds are reserved before a wallet is contacted.
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{Ledger, Store, Transaction};

pub(super) mod sats {
    use serde::{Deserialize, Deserializer, Serializer, de::Error};
    pub fn serialize<S: Serializer>(value: &u64, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&value.to_string())
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
        let s = String::deserialize(deserializer)?;
        if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
            return Err(D::Error::custom(
                "expected satoshis as an unsigned decimal string",
            ));
        }
        s.parse().map_err(D::Error::custom)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Order {
    pub id: String,
    pub account: String,
    pub address: String,
    #[serde(with = "sats")]
    pub amount_sats: u64,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Debug)]
#[serde(rename_all = "snake_case")]
pub(super) enum Status {
    Queued,
    Prepared,
    Broadcast,
    Confirmed,
    Review,
    Cancelled,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Payment {
    pub order: Order,
    pub network: String,
    pub state: Status,
    pub txid: Option<String>,
    // Retain original bytes across every ambiguity, including a reorg.
    pub raw: Option<String>,
}

impl Payment {
    pub fn public(&self) -> Value {
        json!({"id":self.order.id,"account":self.order.account,"address":self.order.address,
               "amount_sats":self.order.amount_sats.to_string(),"state":self.state,"txid":self.txid})
    }
}

#[derive(Default)]
pub(super) struct Balance {
    pub earned: u128,
    reserved: u128,
    paid: u128,
}

impl Balance {
    fn available(&self) -> Result<u128> {
        self.earned
            .checked_sub(self.reserved)
            .and_then(|n| n.checked_sub(self.paid))
            .ok_or_else(|| anyhow::anyhow!("payout journal balance invariant failed"))
    }

    pub fn public(&self, account: &str, address: Option<&String>) -> Result<Value> {
        Ok(
            json!({"account":account,"address":address,"earned_sats":self.earned.to_string(),
            "available_sats":self.available()?.to_string(), "reserved_sats":self.reserved.to_string(),
            "paid_sats":self.paid.to_string()}),
        )
    }
}

impl Status {
    pub fn observable(self) -> bool {
        matches!(self, Self::Broadcast | Self::Confirmed | Self::Review)
    }

    fn amounts(self, sats: u64) -> (u128, u128) {
        let amount = u128::from(sats);
        match self {
            Self::Confirmed => (0, amount),
            Self::Cancelled => (0, 0),
            Self::Queued | Self::Prepared | Self::Broadcast | Self::Review => (amount, 0),
        }
    }
}

impl Ledger {
    pub(super) fn record_payment(&mut self, p: Payment) {
        let b = self.balances.entry(p.order.account.clone()).or_default();
        if let Some(previous) = self.payments.get(&p.order.id) {
            self.review -= u64::from(previous.state == Status::Review);
            let (held, paid) = previous.state.amounts(previous.order.amount_sats);
            b.reserved -= held;
            b.paid -= paid;
        }
        self.review += u64::from(p.state == Status::Review);
        let (held, paid) = p.state.amounts(p.order.amount_sats);
        b.reserved += held;
        b.paid += paid;
        self.payments.insert(p.order.id.clone(), p);
    }
}

impl Store {
    pub(super) fn queue(&mut self, order: Order, cfg: &super::http::Settings) -> Result<Value> {
        self.wal.ready()?;
        ensure!(
            !order.id.is_empty()
                && order.id.len() <= 96
                && order
                    .id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-')),
            "invalid payout ID"
        );
        if let Some(p) = self.ledger.payments.get(&order.id) {
            ensure!(
                p.order == order && p.network == cfg.network,
                "payout ID already used with different parameters"
            );
            return Ok(p.public());
        }
        ensure!(
            cfg.addresses.get(&order.account) == Some(&order.address),
            "destination must match the configured account address"
        );
        ensure!(
            order.amount_sats >= cfg.min_payout_sats
                && order.amount_sats <= bitcoin::Amount::MAX_MONEY.to_sat(),
            "amount outside payout limits"
        );
        let available = self
            .ledger
            .balances
            .get(order.account.as_str())
            .map(Balance::available)
            .transpose()?
            .unwrap_or(0);
        ensure!(
            u128::from(order.amount_sats) <= available,
            "insufficient available balance"
        );
        let p = Payment {
            order,
            network: cfg.network.clone(),
            state: Status::Queued,
            raw: None,
            txid: None,
        };
        let result = p.public();
        self.commit(Transaction::Payment(p))?;
        Ok(result)
    }

    pub(super) fn cancel(&mut self, id: &str) -> Result<Value> {
        self.wal.ready()?;
        let mut p = self.payment(id)?;
        if p.state != Status::Cancelled {
            ensure!(
                p.state == Status::Queued,
                "only an unsigned queued order can be cancelled"
            );
            p.state = Status::Cancelled;
            self.commit(Transaction::Payment(p.clone()))?;
        }
        Ok(p.public())
    }

    pub(super) fn payment(&self, id: &str) -> Result<Payment> {
        self.ledger
            .payments
            .get(id)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("unknown payout ID"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fpps::{Request, http::Settings};
    use std::path::Path;

    fn fixture(path: &Path) -> Store {
        let mut store = Store::open(path, true).unwrap();
        for row in include_str!("../../examples/fpps-day.ndjson").lines() {
            let req: Request = serde_json::from_str(row).unwrap();
            store.respond(req, &mut std::io::sink()).unwrap();
        }
        store
    }

    fn settings() -> Settings {
        toml::from_str(
            r#"
            listen = "127.0.0.1:8080"
            journal = "local.wal"
            operator_token_file = "operator.token"
            network = "regtest"
            min_payout_sats = 10
            [addresses]
            alice = "recipient"
        "#,
        )
        .unwrap()
    }

    #[test]
    fn payout_id_and_reservation_survive_restart_and_cancellation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store.wal");
        let cfg = settings();
        let mut store = fixture(&path);
        let mut order = Order {
            id: "p1".into(),
            account: "alice".into(),
            address: "recipient".into(),
            amount_sats: 190,
        };
        let first = store.queue(order.clone(), &cfg).unwrap();
        drop(store);
        let mut store = Store::open(&path, false).unwrap();
        assert_eq!(store.queue(order.clone(), &cfg).unwrap(), first);
        assert_eq!(store.ledger.balances["alice"].available().unwrap(), 82);
        order.amount_sats += 1;
        assert!(store.queue(order.clone(), &cfg).is_err());
        order.id = "p2".into();
        assert!(store.queue(order.clone(), &cfg).is_err());
        store.cancel("p1").unwrap();
        store.cancel("p1").unwrap();
        assert_eq!(store.ledger.balances["alice"].available().unwrap(), 272);
        assert_eq!(store.queue(order, &cfg).unwrap()["state"], "queued");
    }

    #[test]
    fn reorg_keeps_funds_reserved_and_export_omits_signed_transaction() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store.wal");
        let mut store = fixture(&path);
        let order: Order = serde_json::from_value(json!({"id":"p1","account":"alice",
            "address":"recipient","amount_sats":"190"}))
        .unwrap();
        store.queue(order, &settings()).unwrap();
        let mut p = store.payment("p1").unwrap();
        p.raw = Some("private-signed-transaction".into());
        p.txid = Some("public-txid".into());
        for state in [
            Status::Prepared,
            Status::Broadcast,
            Status::Confirmed,
            Status::Review,
            Status::Confirmed,
        ] {
            p.state = state;
            store.commit(Transaction::Payment(p.clone())).unwrap();
            let balance = &store.ledger.balances["alice"];
            assert_eq!(balance.available().unwrap(), 82);
            assert_eq!(
                balance.paid,
                if state == Status::Confirmed { 190 } else { 0 }
            );
            assert!(store.cancel("p1").is_err());
        }
        drop(store);
        let mut store = Store::open(&path, false).unwrap();
        assert_eq!(store.ledger.balances["alice"].paid, 190);
        let mut exported = Vec::new();
        store.respond(Request::Next(8), &mut exported).unwrap();
        let out = String::from_utf8(exported).unwrap();
        assert!(out.contains("public-txid"));
        assert!(!out.contains("private-signed-transaction"));
    }
}
