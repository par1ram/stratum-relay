use std::{
    collections::HashSet,
    fs,
    net::{IpAddr, SocketAddr},
    path::{Path, PathBuf},
};

use crate::dial_guard::{DialDeferred, DialLimits, DialState, DialStats};
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use tokio::net::{TcpStream, lookup_host};

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pool {
    pub name: String,
    /// TCP host:port. Credentials come from the downstream Stratum session.
    pub address: String,
    /// A pinned authority selects native SV2 on the upstream connection.
    pub sv2_authority: Option<key_utils::Secp256k1PublicKey>,
    pub target_hps: Option<crate::target::Target>,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Inlet {
    pub name: String,
    pub listen: SocketAddr,
    pub initial_pool: String,
    /// Contractual maximum across all equipment behind this connection.
    pub session_ceiling_hps: Option<u64>,
    #[serde(default)]
    pub protocol: Protocol,
}

#[derive(Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Protocol {
    #[default]
    V1,
    V2,
}

#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub control: SocketAddr,
    pub pool_limits: crate::admission::Limits,
    #[serde(skip)]
    pub admission_state: crate::admission::Runtime,
    pub cluster: Option<crate::cluster::Settings>,
    pub pools: Vec<Pool>,
    pub inlets: Vec<Inlet>,
    pub max_sessions: usize,
    pub max_line_bytes: usize,
    pub max_sv2_payload: usize,
    pub sv2_nominal_hps: f32,
    pub sv2_share_ack_secs: u64,
    pub sv2_secret_file: Option<PathBuf>,
    pub max_pending: usize,
    pub upstream_dials: DialLimits,
    #[doc(hidden)]
    #[serde(skip)]
    pub dial_state: DialState,
    pub connect_timeout_ms: u64,
    pub io_timeout_ms: u64,
    pub retry_ms: u64,
    pub upstream_idle_secs: u64,
    pub circuit_failures: u32,
    pub circuit_reset_secs: u64,
    pub ewma_secs: u64,
    pub balance_interval_secs: u64,
    pub max_moves_per_tick: usize,
    pub move_cooldown_secs: u64,
    pub min_samples: u64,
    pub tolerance_hps: f64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            control: SocketAddr::from(([127, 0, 0, 1], 50051)),
            cluster: None,
            pool_limits: Default::default(),
            admission_state: Default::default(),
            pools: Vec::new(),
            inlets: Vec::new(),
            max_sessions: 4096,
            max_line_bytes: 65536,
            max_sv2_payload: 1024 * 1024,
            sv2_nominal_hps: 0.0,
            sv2_share_ack_secs: 300,
            sv2_secret_file: None,
            max_pending: 128,
            upstream_dials: DialLimits::default(),
            dial_state: DialState::default(),
            connect_timeout_ms: 3000,
            io_timeout_ms: 10000,
            retry_ms: 1000,
            upstream_idle_secs: 180,
            circuit_failures: 3,
            circuit_reset_secs: 30,
            ewma_secs: 120,
            balance_interval_secs: 5,
            max_moves_per_tick: 64,
            move_cooldown_secs: 60,
            min_samples: 8,
            tolerance_hps: 10e15,
        }
    }
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let text =
            fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        let mut config: Self = toml::from_str(&text).context("invalid relay configuration")?;
        for pool in &mut config.pools {
            if let Some(target) = &mut pool.target_hps {
                target.resolve(&text)?;
            }
        }
        if let Some(key) = &mut config.sv2_secret_file {
            *key = path.parent().unwrap_or(Path::new(".")).join(&*key);
        }
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<()> {
        self.upstream_dials.validate()?;
        self.pool_limits.validate()?;
        if let Some(cluster) = &self.cluster {
            cluster.validate()?;
        }
        ensure!(
            self.control.ip().is_loopback() && self.control.port() != 0,
            "control requires a loopback address and a nonzero port"
        );
        ensure!(
            !self.pools.is_empty() && self.pools.len() <= 64,
            "configure 1 to 64 pools"
        );
        ensure!(
            !self.inlets.is_empty() && self.inlets.len() <= 64,
            "configure 1 to 64 inlets"
        );
        let mut names = HashSet::new();
        let mut pool_addrs = HashSet::new();
        for pool in &self.pools {
            ensure!(
                valid_name(&pool.name) && names.insert(&pool.name),
                "pool names must be distinct identifiers of up to 64 bytes"
            );
            let (host, port) = pool
                .address
                .rsplit_once(':')
                .context("pool address requires host:port")?;
            ensure!(
                !host.is_empty()
                    && !host.contains(['/', '@'])
                    && !host.chars().any(char::is_whitespace)
                    && port.parse::<u16>().is_ok_and(|p| p > 0),
                "invalid address for pool {}",
                pool.name
            );
            if let Ok(peer) = pool.address.parse::<SocketAddr>() {
                self.check_peer(peer)?;
            } else if host.trim_end_matches('.').eq_ignore_ascii_case("localhost") {
                let port = port.parse::<u16>()?;
                self.check_peer(SocketAddr::new(
                    IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
                    port,
                ))?;
                self.check_peer(SocketAddr::new(
                    IpAddr::V6(std::net::Ipv6Addr::LOCALHOST),
                    port,
                ))?;
            }
            let canonical = if let Ok(peer) = pool.address.parse::<SocketAddr>() {
                SocketAddr::new(peer.ip().to_canonical(), peer.port()).to_string()
            } else {
                format!(
                    "{}:{}",
                    host.trim_end_matches('.').to_ascii_lowercase(),
                    port.parse::<u16>()?
                )
            };
            ensure!(
                pool_addrs.insert(canonical),
                "pool addresses must be distinct"
            );
        }
        ensure!(
            self.pools.iter().filter(|p| p.target_hps.is_none()).count() == 1,
            "exactly one pool must receive the remaining hashrate (omit target_hps)"
        );
        let mut inlets = HashSet::new();
        let mut listeners = vec![self.control];
        for inlet in &self.inlets {
            ensure!(
                valid_name(&inlet.name) && inlets.insert(&inlet.name),
                "inlet names must be distinct identifiers of up to 64 bytes"
            );
            ensure!(
                names.contains(&inlet.initial_pool),
                "unknown initial_pool for inlet {}",
                inlet.name
            );
            ensure!(
                inlet.session_ceiling_hps != Some(0),
                "session_ceiling_hps must be positive"
            );
            if inlet.protocol == Protocol::V2 {
                ensure!(
                    self.sv2_secret_file.is_some(),
                    "native V2 inlet requires sv2_secret_file"
                );
                ensure!(
                    self.pools
                        .iter()
                        .any(|p| p.name == inlet.initial_pool && p.sv2_authority.is_some()),
                    "native V2 inlet {} requires a V2 initial pool",
                    inlet.name
                );
            }
            ensure!(
                inlet.listen.port() != 0
                    && !listeners
                        .iter()
                        .any(|&bound| listen_overlap(bound, inlet.listen)),
                "invalid or overlapping listen address {}",
                inlet.listen
            );
            listeners.push(inlet.listen);
        }
        ensure!(
            (1..=65536).contains(&self.max_sessions),
            "max_sessions must be in 1..=65536"
        );
        ensure!(
            (256..=1048576).contains(&self.max_line_bytes),
            "max_line_bytes must be in 256..=1048576"
        );
        ensure!(
            (256..=0xff_ffff).contains(&self.max_sv2_payload),
            "max_sv2_payload must be in 256..=16777215"
        );
        ensure!(
            self.sv2_nominal_hps.is_finite() && self.sv2_nominal_hps >= 0.0,
            "sv2_nominal_hps must be finite and nonnegative"
        );
        ensure!(
            (1..=8192).contains(&self.max_pending),
            "max_pending must be in 1..=8192"
        );
        for (key, value) in [
            ("connect_timeout_ms", self.connect_timeout_ms),
            ("io_timeout_ms", self.io_timeout_ms),
            ("retry_ms", self.retry_ms),
        ] {
            ensure!((1..=600000).contains(&value), "{key} must be in 1..=600000");
        }
        for (key, value) in [
            ("upstream_idle_secs", self.upstream_idle_secs),
            ("circuit_reset_secs", self.circuit_reset_secs),
            ("ewma_secs", self.ewma_secs),
            ("balance_interval_secs", self.balance_interval_secs),
            ("sv2_share_ack_secs", self.sv2_share_ack_secs),
            ("move_cooldown_secs", self.move_cooldown_secs),
        ] {
            ensure!((1..=86400).contains(&value), "{key} must be in 1..=86400");
        }
        ensure!(
            (1..=256).contains(&self.max_moves_per_tick),
            "max_moves_per_tick must be in 1..=256"
        );
        ensure!(
            self.circuit_failures > 0 && self.min_samples > 0,
            "circuit_failures and min_samples must be positive"
        );
        ensure!(
            self.tolerance_hps.is_finite() && self.tolerance_hps >= 0.0,
            "tolerance_hps must be finite and nonnegative"
        );
        Ok(())
    }

    fn check_peer(&self, peer: SocketAddr) -> Result<()> {
        let ip = peer.ip().to_canonical();
        ensure!(!ip.is_unspecified(), "upstream address must name a host");
        let mut wildcard = false;
        for listen in self
            .inlets
            .iter()
            .map(|inlet| inlet.listen)
            .chain([self.control])
        {
            if peer.port() != listen.port() {
                continue;
            }
            let bound = listen.ip().to_canonical();
            ensure!(bound != ip, "upstream {peer} points to a relay listener");
            // An IPv6 wildcard may also accept IPv4-mapped connections.
            wildcard |= bound.is_unspecified() && (bound.is_ipv6() || ip.is_ipv4());
        }
        if wildcard {
            ensure!(
                !ip.is_loopback()
                    && !if_addrs::get_if_addrs()?
                        .iter()
                        .any(|i| i.ip().to_canonical() == ip),
                "upstream {peer} points to a local wildcard listener"
            );
        }
        Ok(())
    }

    async fn pool_destinations(&self, pool: usize) -> Result<Vec<SocketAddr>> {
        let address = &self.pools[pool].address;
        let peers: Vec<_> = lookup_host(address).await?.collect();
        ensure!(
            !peers.is_empty(),
            "no addresses for pool {}",
            self.pools[pool].name
        );
        for &peer in &peers {
            self.check_peer(peer)?;
        }
        Ok(peers)
    }

    pub(crate) async fn connect_pool(&self, pool: usize) -> Result<TcpStream> {
        use std::sync::atomic::Ordering;

        let guard = self
            .dial_state
            .pool(pool, self.pools.len(), self.upstream_dials);
        let _slot = guard.enter()?;
        let mut peers = self.pool_destinations(pool).await?;
        let n = peers.len();
        let first = guard.next_peer.load(Ordering::Relaxed) % n;
        peers.rotate_left(first);
        // Charge every actual candidate. A single slice passed to connect()
        // can try several addresses internally and escape the pool budget.
        let mut last_error = None;
        for (index, peer) in peers.into_iter().enumerate() {
            if index != 0 {
                guard.preflight()?;
            }
            let ticket = if self.cluster.is_some() {
                Some(
                    crate::cluster::admit_dial(self, pool)
                        .await
                        .inspect_err(|_| guard.cluster_refused())
                        .context(DialDeferred("cluster dial permit unavailable"))?,
                )
            } else {
                None
            };
            // A failed or timed-out first address must not starve the next
            // DNS candidate when the configured burst is just one attempt.
            guard
                .next_peer
                .store((first + index + 1) % n, Ordering::Relaxed);
            guard.start_tcp(ticket.as_ref().map(|grant| grant.latest_start.into_std()))?;
            let connecting = TcpStream::connect(peer);
            let result = if let Some(grant) = &ticket {
                tokio::time::timeout_at(grant.until(), connecting)
                    .await
                    .unwrap_or_else(|_| Err(std::io::ErrorKind::TimedOut.into()))
            } else {
                connecting.await
            };
            drop(ticket);
            match result {
                Ok(stream) => {
                    guard
                        .next_peer
                        .store((first + index) % n, Ordering::Relaxed);
                    return Ok(stream);
                }
                Err(error) => last_error = Some(error),
            }
        }
        Err(last_error.context("no resolved pool addresses")?.into())
    }

    pub fn dial_stats(&self, pool: usize) -> DialStats {
        self.dial_state.stats(pool)
    }

    pub async fn check_addresses(&self) -> Result<()> {
        self.sv2_identity()?;
        // Only same-port DNS names can alias a listener. Other endpoints can be
        // validated offline, and temporarily unavailable pools can still fail over.
        for (i, pool) in self.pools.iter().enumerate() {
            let port = pool
                .address
                .rsplit_once(':')
                .and_then(|(_, p)| p.parse::<u16>().ok());
            if pool.address.parse::<SocketAddr>().is_err()
                && self
                    .inlets
                    .iter()
                    .map(|v| v.listen)
                    .chain([self.control])
                    .any(|a| Some(a.port()) == port)
            {
                tokio::time::timeout(
                    std::time::Duration::from_millis(self.connect_timeout_ms),
                    self.pool_destinations(i),
                )
                .await
                .context("checking upstream DNS timed out")??;
            }
        }
        Ok(())
    }

    pub fn pool_index(&self, name: &str) -> Option<usize> {
        self.pools.iter().position(|p| p.name == name)
    }

    pub(crate) fn sv2_identity(&self) -> Result<Option<[u8; 32]>> {
        self.sv2_secret_file
            .as_ref()
            .map(|path| {
                let key = fs::read_to_string(path)
                    .with_context(|| format!("reading SV2 authority {}", path.display()))?;
                Ok(key
                    .trim()
                    .parse::<key_utils::Secp256k1SecretKey>()
                    .context("invalid SV2 authority secret file")?
                    .into_bytes())
            })
            .transpose()
    }
}

fn listen_overlap(a: SocketAddr, b: SocketAddr) -> bool {
    let (a_ip, b_ip) = (a.ip().to_canonical(), b.ip().to_canonical());
    a.port() == b.port()
        && a_ip.is_ipv4() == b_ip.is_ipv4()
        && (a_ip == b_ip || a_ip.is_unspecified() || b_ip.is_unspecified())
}

fn valid_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-.".contains(&b))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn concurrent_callers_share_the_pool_budget_and_open_only_granted_sockets() {
        use futures_util::future::join_all;
        use std::time::{Duration, Instant};
        use tokio::{net::TcpListener, time::timeout};

        for pool_count in [5, 10] {
            let mut cfg = Config {
                upstream_dials: DialLimits {
                    per_second: 1,
                    burst: 2,
                    max_in_flight: 2,
                },
                ..Config::default()
            };
            let mut listeners = Vec::new();
            for index in 0..pool_count {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                cfg.pools.push(Pool {
                    name: format!("pool-{index}"),
                    address: listener.local_addr().unwrap().to_string(),
                    sv2_authority: None,
                    target_hps: None,
                });
                listeners.push(listener);
            }
            let before = Instant::now();
            let opened =
                join_all((0..pool_count * 16).map(|i| cfg.connect_pool(i % pool_count))).await;
            let upper = 2 + before.elapsed().as_secs();
            let probes = listeners.into_iter().enumerate().map(|(i, listener)| {
                let expected = opened
                    .iter()
                    .skip(i)
                    .step_by(pool_count)
                    .filter(|r| r.is_ok())
                    .count() as u64;
                let stats = cfg.dial_stats(i);
                async move {
                    assert!((1..=upper).contains(&expected));
                    assert_eq!(stats.physical_attempts, expected);
                    assert_eq!(stats.local_refusals, 16 - expected);
                    for _ in 0..expected {
                        timeout(Duration::from_secs(2), listener.accept())
                            .await
                            .expect("successful connect never reached its listener")
                            .unwrap();
                    }
                    assert!(
                        timeout(Duration::from_millis(50), listener.accept())
                            .await
                            .is_err(),
                        "pool accepted an unaccounted dial"
                    );
                }
            });
            join_all(probes).await;
        }
    }

    #[test]
    fn textual_aliases_cannot_split_a_pool_budget() {
        let mut cfg: Config = toml::from_str(include_str!("../relay.example.toml")).unwrap();
        for (one, two) in [
            ("Pool.Example:50000", "pool.example.:50000"),
            ("127.0.0.1:51000", "[::ffff:127.0.0.1]:51000"),
        ] {
            cfg.pools[0].address = one.into();
            cfg.pools[1].address = two.into();
            assert!(cfg.validate().unwrap_err().to_string().contains("distinct"));
        }
    }

    #[test]
    fn rejects_self_routes_but_allows_remote_pools_on_the_mining_port() {
        let mut cfg: Config = toml::from_str(include_str!("../relay.example.toml")).unwrap();
        for address in [
            "127.0.0.1:3333",
            "localhost:3334",
            "[::ffff:127.0.0.1]:3333",
            "127.0.0.1:50051",
        ] {
            cfg.pools[0].address = address.into();
            assert!(cfg.validate().is_err(), "{address}");
        }
        cfg.inlets[0].listen = "0.0.0.0:3333".parse().unwrap();
        cfg.pools[0].address = "127.0.0.2:3333".into();
        assert!(cfg.validate().is_err());
        cfg.pools[0].address = "192.0.2.19:3333".into();
        cfg.validate().unwrap();
        cfg.inlets[1].listen = "127.0.0.1:3333".parse().unwrap();
        assert!(cfg.validate().is_err());
    }
}
