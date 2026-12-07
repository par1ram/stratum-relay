//! Bitcoin Core owns keys and coin selection. Only a journalled transaction may be broadcast.
use std::{
    io::Write,
    path::PathBuf,
    process::{Command, Stdio},
    str::FromStr,
};

use super::payout::{Order, Payment, Status};
use anyhow::{Context, Result, bail, ensure};
use bitcoin::{Address, Amount, Denomination, Network, Transaction, consensus::deserialize};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Wallet {
    pub cli: PathBuf,
    pub datadir: PathBuf,
    pub name: String,
    pub rpc_port: u16,
    pub fee_sat_vb: u32,
    pub max_fee_sats: u64,
    pub confirmations: u32,
}

pub(super) fn network(name: &str) -> Result<Network> {
    match name {
        "mainnet" => Ok(Network::Bitcoin),
        "testnet4" => Ok(Network::Testnet4),
        "signet" => Ok(Network::Signet),
        "regtest" => Ok(Network::Regtest),
        _ => bail!("unknown Bitcoin network"),
    }
}

pub(super) fn address(text: &str, chain: &str) -> Result<Address> {
    Address::from_str(text)?
        .require_network(network(chain)?)
        .context("address does not match payout network")
}

#[derive(Debug)]
struct RpcError {
    method: String,
    message: String,
    code: Option<i32>,
}

impl std::fmt::Display for RpcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Bitcoin Core {}: {}", self.method, self.message)
    }
}
impl std::error::Error for RpcError {}

impl Wallet {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.cli.is_absolute() && self.datadir.is_absolute(),
            "wallet cli and datadir require absolute paths"
        );
        ensure!(
            !self.name.is_empty() && !self.name.contains(['\n', '\r']) && self.rpc_port > 0,
            "invalid wallet settings"
        );
        ensure!(
            self.fee_sat_vb > 0 && self.max_fee_sats > 0 && self.confirmations > 0,
            "wallet fees and confirmations must be positive"
        );
        Ok(())
    }

    fn rpc(&self, chain: &str, method: &str, args: &[&str]) -> Result<Value> {
        let chain = if chain == "mainnet" { "main" } else { chain };
        let mut child = Command::new(&self.cli)
            .arg(format!("-datadir={}", self.datadir.display()))
            .arg(format!("-chain={chain}"))
            .arg("-rpcconnect=127.0.0.1")
            .arg(format!("-rpcport={}", self.rpc_port))
            .arg(format!("-rpcwallet={}", self.name))
            .arg("-rpcclienttimeout=12")
            .arg("-stdin")
            .arg(method)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .context("starting configured bitcoin-cli")?;
        let mut input = child.stdin.take().context("opening bitcoin-cli stdin")?;
        let write = args.iter().try_for_each(|s| writeln!(input, "{s}"));
        drop(input);
        let output = child.wait_with_output()?;
        if !output.status.success() {
            let message = String::from_utf8_lossy(&output.stderr).trim().to_owned();
            let code = message
                .lines()
                .find_map(|line| line.strip_prefix("error code: ")?.trim().parse().ok());
            return Err(RpcError {
                method: method.to_owned(),
                message,
                code,
            }
            .into());
        }
        write?;
        let text = std::str::from_utf8(&output.stdout)?.trim();
        if method == "sendrawtransaction" {
            return Ok(Value::String(text.to_owned()));
        }
        serde_json::from_str(text).context("invalid Bitcoin Core JSON response")
    }

    pub fn check_chain(&self, chain: &str) -> Result<()> {
        let info = self.rpc(chain, "getblockchaininfo", &[])?;
        let expected = if chain == "mainnet" { "main" } else { chain };
        ensure!(
            info["chain"] == expected,
            "Bitcoin Core reports another chain"
        );
        let wallet = self.rpc(chain, "getwalletinfo", &[])?;
        ensure!(
            wallet["walletname"] == self.name,
            "Bitcoin Core wallet mismatch"
        );
        Ok(())
    }

    // A previous wallet backup or a second spending application can contain outgoing
    // transactions that this ledger never reserved. Refuse to open the spending service.
    pub fn check_history(&self, chain: &str, ledger: &super::Ledger) -> Result<()> {
        self.check_chain(chain)?;
        let known: std::collections::BTreeSet<_> = ledger
            .payments
            .values()
            .filter_map(|p| p.txid.as_deref())
            .collect();
        let mut skip = 0u64;
        loop {
            let history = self.rpc(chain, "listtransactions", &["*", "1000", &skip.to_string()])?;
            let entries = history.as_array().context("invalid wallet history")?;
            for entry in entries.iter().filter(|e| e["category"] == "send") {
                let id = entry["txid"].as_str().context("missing wallet txid")?;
                ensure!(
                    known.contains(id),
                    "wallet contains an outgoing transaction absent from journal; reconcile backups"
                );
            }
            if entries.len() < 1000 {
                break;
            }
            skip = skip.checked_add(1000).context("wallet history overflow")?;
        }
        Ok(())
    }

    pub fn prepare(&self, chain: &str, order: &Order) -> Result<(String, String)> {
        let destination = address(&order.address, chain)?;
        let btc = Amount::from_sat(order.amount_sats).to_string_in(Denomination::Bitcoin);
        let outputs = json!([{(order.address.clone()): btc}]).to_string();
        let options =
            json!({"fee_rate":self.fee_sat_vb,"replaceable":false,"minconf":1}).to_string();
        let funded = self.rpc(
            chain,
            "walletcreatefundedpsbt",
            &["[]", &outputs, "0", &options],
        )?;
        let fee = bigdecimal::BigDecimal::from_str(&funded["fee"].to_string())?.to_plain_string();
        let fee = Amount::from_str_in(&fee, Denomination::Bitcoin)?.to_sat();
        ensure!(
            fee <= self.max_fee_sats,
            "wallet fee exceeds configured limit"
        );
        let psbt = funded["psbt"].as_str().context("missing funded PSBT")?;
        let signed = self.rpc(chain, "walletprocesspsbt", &[psbt])?;
        ensure!(
            signed["complete"] == true,
            "wallet could not completely sign payout"
        );
        let final_tx = self.rpc(
            chain,
            "finalizepsbt",
            &[signed["psbt"].as_str().context("missing signed PSBT")?],
        )?;
        ensure!(
            final_tx["complete"] == true,
            "incomplete finalized transaction"
        );
        let raw = final_tx["hex"]
            .as_str()
            .context("missing transaction bytes")?;
        let tx: Transaction = deserialize(&hex::decode(raw)?)?;
        let change = funded["changepos"]
            .as_i64()
            .context("missing change position")?;
        ensure!(
            (change == -1 && tx.output.len() == 1)
                || ((0..=1).contains(&change) && tx.output.len() == 2),
            "unexpected transaction outputs"
        );
        for (i, out) in tx.output.iter().enumerate() {
            if i as i64 == change {
                let address = Address::from_script(&out.script_pubkey, network(chain)?)?;
                let info = self.rpc(chain, "getaddressinfo", &[&address.to_string()])?;
                ensure!(
                    info["ismine"] == true && info["ischange"] == true,
                    "wallet does not own payout change"
                );
            } else {
                ensure!(
                    out.script_pubkey == destination.script_pubkey()
                        && out.value.to_sat() == order.amount_sats,
                    "signed payment differs from requested destination or amount"
                );
            }
        }
        Ok((tx.compute_txid().to_string(), raw.to_owned()))
    }

    fn known(&self, chain: &str, txid: &str) -> Result<(i64, bool, bool)> {
        let tx = self.rpc(chain, "gettransaction", &[txid])?;
        let conf = tx["confirmations"]
            .as_i64()
            .context("missing confirmations")?;
        let conflicted = conf < 0
            || tx["details"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|d| d["abandoned"] == true);
        let seen = if conf > 0 || conflicted {
            conf > 0
        } else {
            match self.rpc(chain, "getmempoolentry", &[txid]) {
                Ok(_) => true,
                Err(e)
                    if e.downcast_ref::<RpcError>()
                        .is_some_and(|rpc| rpc.code == Some(-5)) =>
                {
                    false
                }
                Err(e) => return Err(e),
            }
        };
        Ok((conf, seen, conflicted))
    }

    fn observed_state(&self, chain: &str, txid: &str) -> Result<Status> {
        let (confirmations, seen, conflicted) = self.known(chain, txid)?;
        Ok(if conflicted || !seen {
            Status::Review
        } else if confirmations >= i64::from(self.confirmations) {
            Status::Confirmed
        } else {
            Status::Broadcast
        })
    }

    pub fn reconcile(&self, p: &mut Payment) -> Result<()> {
        ensure!(p.state.observable(), "only sent payments can be reconciled");
        self.check_chain(&p.network)?;
        p.state = self.observed_state(
            &p.network,
            p.txid.as_deref().context("missing journalled txid")?,
        )?;
        Ok(())
    }

    pub fn advance(&self, p: &mut Payment) -> Result<()> {
        if p.state.observable() {
            return self.reconcile(p);
        }
        let chain = &p.network;
        self.check_chain(chain)?;
        match p.state {
            Status::Queued => {
                let (txid, raw) = self.prepare(chain, &p.order)?;
                p.txid = Some(txid);
                p.raw = Some(raw);
                p.state = Status::Prepared;
            }
            Status::Prepared => {
                let id = p.txid.as_deref().context("missing journalled txid")?;
                let raw = p.raw.as_deref().context("missing journalled transaction")?;
                // Retry the identical bytes if an earlier RPC reply or WAL commit was lost.
                p.state = match self.rpc(chain, "sendrawtransaction", &[raw]) {
                    Ok(sent) => {
                        ensure!(sent == id, "broadcast txid mismatch");
                        Status::Broadcast
                    }
                    Err(send_err) => self.observed_state(chain, id).map_err(|_| send_err)?,
                };
            }
            _ => bail!("payout cannot be advanced"),
        }
        Ok(())
    }
}
