#![forbid(unsafe_code)]

use std::{env, path::Path, time::Duration};

use anyhow::{Context, Result, bail};
use stratum_relay::{balancer, cluster, config::Config, control, rpc, runtime};
use tokio_util::sync::CancellationToken;

const USAGE: &str = "Usage:
  stratum-relay relay CONFIG                  Start Stratum listeners and gRPC control
  stratum-relay balancer CONFIG               Balance sessions through gRPC
  stratum-relay status CONFIG                 Print live telemetry as JSON
  stratum-relay cluster-status CONFIG         Print membership, shared targets and reserved moves
  stratum-relay move CONFIG SESSION EPOCH POOL Queue a move for a specific route
  stratum-relay sv2-keygen FILE               Create a relay authority key and print its public key
  stratum-relay fpps WAL ingest|settle         Read trusted share batches or a UTC day policy from stdin
  stratum-relay fpps WAL session              Serve local requests over stdin/stdout with one open store
  stratum-relay fpps WAL next CURSOR          Read the next committed transaction (first cursor 0)
  stratum-relay fpps WAL report UTC_DAY        Print the committed daily credits (satoshis)
  stratum-relay fpps WAL minutes UTC_DAY       Print per-account minute totals of accepted work
  stratum-relay payouts-init CONFIG           Provision a payout journal and bind its wallet
  stratum-relay payouts CONFIG                Start the FPPS API and Dioxus payout console
  stratum-relay check CONFIG                  Validate configuration";

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "stratum_relay=info".into()),
        )
        .with_writer(std::io::stderr)
        .init();
    let args: Vec<_> = env::args().skip(1).collect();
    if matches!(args.as_slice(), [flag] if flag == "--help" || flag == "-h") {
        println!("{USAGE}");
        return Ok(());
    }
    let [mode, file, rest @ ..] = &args[..] else {
        bail!("{USAGE}")
    };
    if mode == "fpps" {
        return stratum_relay::fpps::run(Path::new(file), rest);
    }
    if matches!(mode.as_str(), "payouts" | "payouts-init") && rest.is_empty() {
        return stratum_relay::fpps::serve_http(Path::new(file), mode == "payouts-init").await;
    }
    if mode == "sv2-keygen" && rest.is_empty() {
        println!("{}", stratum_relay::keygen(Path::new(file))?);
        return Ok(());
    }
    let config = Config::load(Path::new(file))?;
    match (mode.as_str(), rest) {
        ("check", []) => {
            config.check_addresses().await?;
            println!("valid");
        }
        ("cluster-status", []) => {
            let settings = config
                .cluster
                .as_ref()
                .context("cluster-status requires [cluster]")?;
            println!(
                "{}",
                serde_json::to_string_pretty(&cluster::status(settings).await?)?
            );
        }
        ("status", []) => {
            let view = control::client(config.control)?
                .snapshot(rpc::Empty {})
                .await?
                .into_inner();
            println!("{}", serde_json::to_string_pretty(&view)?);
        }
        ("move", [session, epoch, pool]) => {
            let command = rpc::MoveCommand {
                session_id: session.parse().context("session must be a uint64")?,
                expected_epoch: epoch.parse().context("epoch must be a uint64")?,
                pool: pool.clone(),
            };
            let result = control::client(config.control)?
                .r#move(command)
                .await?
                .into_inner();
            println!("{}", result.outcome);
        }
        ("relay" | "balancer", []) => {
            let shutdown = CancellationToken::new();
            let service = async {
                if mode == "relay" {
                    runtime::serve(config, shutdown.clone()).await
                } else if config.cluster.is_some() {
                    cluster::serve(config, shutdown.clone()).await
                } else {
                    balancer::run(
                        config.control,
                        Duration::from_secs(config.balance_interval_secs),
                        config.max_moves_per_tick,
                        shutdown.clone(),
                    )
                    .await
                }
            };
            tokio::pin!(service);
            tokio::select! {
                result = &mut service => result?,
                result = shutdown_signal() => {
                    result?;
                    shutdown.cancel();
                    service.await?;
                }
            }
        }
        _ => bail!("{USAGE}"),
    }
    Ok(())
}

#[cfg(unix)]
async fn shutdown_signal() -> std::io::Result<()> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut term = signal(SignalKind::terminate())?;
    tokio::select! {
        result = tokio::signal::ctrl_c() => result,
        _ = term.recv() => Ok(()),
    }
}

#[cfg(not(unix))]
async fn shutdown_signal() -> std::io::Result<()> {
    tokio::signal::ctrl_c().await
}
