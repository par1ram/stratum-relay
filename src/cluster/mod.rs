//! A single coordinator serializes grants. Relays own TCP sessions and dial out
//! to it on a shared endpoint. Pool traffic requires fresh credit from this authority.
mod fleet;
mod permits;

use std::{
    env, fs,
    net::{IpAddr, SocketAddr},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use subtle::ConstantTimeEq;
use tokio::{
    sync::Semaphore,
    time::{MissedTickBehavior, interval_at},
};
use tokio_util::sync::CancellationToken;
use tonic::{
    Request, Response, Status,
    metadata::{Ascii, MetadataValue},
    service::interceptor::InterceptedService,
    transport::{
        Certificate, Channel, ClientTlsConfig, Endpoint, Identity, Server, ServerTlsConfig, Uri,
    },
};
use tracing::Instrument;

use crate::{
    config::Config,
    control::MAX_TELEMETRY_BYTES,
    rpc::{
        self,
        fleet_control_client::FleetControlClient,
        fleet_control_server::{FleetControl, FleetControlServer},
    },
    state::Registry,
};
use fleet::Fleet;

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    pub endpoint: String,
    pub listen: Option<SocketAddr>,
}

impl Settings {
    fn address(&self) -> Result<(Uri, SocketAddr)> {
        let uri: Uri = self.endpoint.parse().context("invalid cluster.endpoint")?;
        let scheme = uri.scheme_str();
        let host = uri.host().context("cluster.endpoint requires a host")?;
        ensure!(
            matches!(scheme, Some("http" | "https"))
                && !uri.authority().is_some_and(|a| a.as_str().contains('@'))
                && matches!(
                    uri.path_and_query().map(|p| p.as_str()),
                    None | Some("" | "/")
                ),
            "cluster.endpoint requires http(s)://host:port"
        );
        let secure = scheme == Some("https");
        let ip = host.trim_matches(['[', ']']).parse::<IpAddr>().ok();
        let default_ip = ip
            .filter(IpAddr::is_loopback)
            .unwrap_or(IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED));
        let listen = self.listen.unwrap_or(SocketAddr::new(
            default_ip,
            uri.port_u16().unwrap_or(if secure { 443 } else { 80 }),
        ));
        ensure!(
            listen.port() != 0 && uri.port_u16() != Some(0),
            "cluster port must be nonzero"
        );
        ensure!(
            secure || (ip.is_some_and(|ip| ip.is_loopback()) && listen.ip().is_loopback()),
            "cluster connections outside loopback require https"
        );
        Ok((uri, listen))
    }
    pub(crate) fn validate(&self) -> Result<()> {
        self.address().map(|_| ())
    }
}

fn bearer(secure: bool) -> Result<Option<MetadataValue<Ascii>>> {
    let token = match env::var("STRATUM_CLUSTER_TOKEN") {
        Ok(t) => t,
        Err(env::VarError::NotPresent) if !secure => return Ok(None),
        Err(e) => {
            return Err(e).context("STRATUM_CLUSTER_TOKEN is required for TLS cluster access");
        }
    };
    ensure!(
        !token.is_empty() && token.bytes().all(|c| c.is_ascii_graphic()),
        "invalid cluster token"
    );
    let mut value: MetadataValue<Ascii> = format!("Bearer {token}").parse()?;
    value.set_sensitive(true);
    Ok(Some(value))
}
fn request<T>(value: T, auth: &Option<MetadataValue<Ascii>>, budget: Duration) -> Request<T> {
    let mut req = Request::new(value);
    if let Some(token) = auth {
        req.metadata_mut().insert("authorization", token.clone());
    }
    req.set_timeout(budget);
    req
}

#[derive(Clone)]
pub(crate) struct Client {
    rpc: FleetControlClient<Channel>,
    auth: Option<MetadataValue<Ascii>>,
}
impl Client {
    pub(crate) fn new(settings: &Settings) -> Result<Self> {
        let (uri, _) = settings.address()?;
        let secure = uri.scheme_str() == Some("https");
        let mut endpoint = Endpoint::from(uri).connect_timeout(Duration::from_secs(3));
        if secure {
            let tls = if let Some(path) = env::var_os("STRATUM_CLUSTER_CA") {
                ClientTlsConfig::new().ca_certificate(Certificate::from_pem(
                    fs::read(path).context("reading cluster CA")?,
                ))
            } else {
                ClientTlsConfig::new().with_webpki_roots()
            };
            endpoint = endpoint.tls_config(tls)?;
        }
        Ok(Self {
            rpc: FleetControlClient::new(endpoint.connect_lazy())
                .max_encoding_message_size(MAX_TELEMETRY_BYTES),
            auth: bearer(secure)?,
        })
    }
}
pub async fn status(settings: &Settings) -> Result<rpc::FleetStatus> {
    let mut client = Client::new(settings)?;
    let budget = Duration::from_secs(5);
    Ok(tokio::time::timeout(
        budget,
        client
            .rpc
            .status(request(rpc::Empty {}, &client.auth, budget)),
    )
    .await??
    .into_inner())
}

async fn report_once(
    client: &mut Client,
    registry: &Arc<Registry>,
    instance: [u8; 16],
    sequence: u64,
    period: Duration,
) -> Result<Vec<rpc::ExchangeCommand>> {
    let started = Instant::now();
    let source = registry.clone();
    // Finish this snapshot before another tick can start a blocking task.
    let snapshot = tokio::task::spawn_blocking(move || source.snapshot()).await?;
    let remaining = period
        .checked_sub(started.elapsed())
        .context("snapshot expired before reporting")?;
    let msg = rpc::NodeReport {
        instance: instance.to_vec(),
        sequence,
        snapshot: Some(snapshot),
    };
    let reply = tokio::time::timeout(
        remaining,
        client.rpc.report(request(msg, &client.auth, remaining)),
    )
    .await
    .context("expired cluster cycle")??
    .into_inner();
    ensure!(started.elapsed() < period, "expired cluster reply");
    ensure!(
        reply.instance == instance && reply.sequence == sequence,
        "mismatched cluster reply"
    );
    Ok(reply.actions)
}

pub(crate) async fn report_loop(registry: Arc<Registry>, stop: CancellationToken) -> Result<()> {
    let cfg = &registry.config;
    let mut client = Client::new(cfg.cluster.as_ref().context("missing cluster settings")?)?;
    let instance = cfg.admission_state.owner();
    let span = tracing::info_span!("cluster_reporter", instance=%hex::encode(instance));
    tracing::info!(parent: &span, "relay reporting to fleet coordinator");
    let period = Duration::from_secs(cfg.balance_interval_secs);
    // Stagger a simultaneous fleet rollout instead of synchronizing full snapshots.
    let phase = Duration::from_millis(rand::random_range(0..period.as_millis() as u64));
    let mut tick = interval_at(tokio::time::Instant::now() + phase, period);
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    for sequence in 1..=u64::MAX {
        tokio::select! {
            _ = stop.cancelled() => return Ok(()),
            _ = tick.tick() => {}
        }
        let cycle = report_once(&mut client, &registry, instance, sequence, period);
        let outcome = tokio::select! {
            _ = stop.cancelled() => return Ok(()),
            result = cycle.instrument(span.clone()) => result
        };
        let _entered = span.enter();
        match outcome {
            Ok(actions) => {
                for pair in actions {
                    if let Err(outcome) = registry.cluster_action(&pair, sequence) {
                        for cmd in pair.first.iter().chain(&pair.second) {
                            let id =
                                crate::state::HandoffId::fleet(instance, sequence, cmd.session_id);
                            tracing::info!(handoff_id=%id,stage="declined",session=cmd.session_id,expected_epoch=cmd.expected_epoch,pool=%cmd.pool,?outcome,"handoff");
                        }
                    }
                }
            }
            Err(e) => tracing::warn!(sequence, reason=%e, "cluster control unavailable"),
        }
    }
    anyhow::bail!("cluster sequence exhausted")
}

struct Service {
    permits: permits::Authority,
    state: Arc<Mutex<Fleet>>,
    slots: Arc<Semaphore>,
    period: Duration,
}
#[tonic::async_trait]
impl FleetControl for Service {
    async fn reserve(
        &self,
        req: Request<rpc::ReserveRoute>,
    ) -> Result<Response<rpc::Empty>, Status> {
        self.permits.reserve(req.into_inner()).map(Response::new)
    }
    async fn renew(
        &self,
        req: Request<rpc::RenewRoutes>,
    ) -> Result<Response<rpc::RenewedRoutes>, Status> {
        self.permits.renew(req.into_inner()).map(Response::new)
    }
    async fn dial(&self, req: Request<rpc::PoolKey>) -> Result<Response<rpc::DialTicket>, Status> {
        self.permits.dial(req.into_inner()).map(Response::new)
    }
    async fn finish_dial(
        &self,
        req: Request<rpc::DialTicket>,
    ) -> Result<Response<rpc::Empty>, Status> {
        self.permits
            .finish_dial(req.into_inner())
            .map(Response::new)
    }
    async fn traffic(
        &self,
        req: Request<rpc::TrafficRequest>,
    ) -> Result<Response<rpc::TrafficCredit>, Status> {
        self.permits.traffic(req.into_inner()).map(Response::new)
    }
    async fn report(
        &self,
        req: Request<rpc::NodeReport>,
    ) -> Result<Response<rpc::Decisions>, Status> {
        let arrived = Instant::now();
        let period = self.period;
        // FIFO admission absorbs a simultaneous rollout. The blocking task
        // retains its permit even if the caller disconnects during planning.
        let permit = tokio::time::timeout(period, self.slots.clone().acquire_owned())
            .await
            .map_err(|_| Status::deadline_exceeded("report expired waiting for admission"))?
            .map_err(|_| Status::unavailable("coordinator shutting down"))?;
        let shared = self.state.clone();
        let mut msg = req.into_inner();
        let authority = self.permits.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let mut state = shared
                .lock()
                .map_err(|_| Status::internal("coordinator state unavailable"))?;
            let now = Instant::now();
            if now.duration_since(arrived) >= period {
                return Err(Status::deadline_exceeded(
                    "report expired waiting for planner",
                ));
            }
            if let Some(view) = &mut msg.snapshot {
                authority.planner_limits(view, now);
            }
            let result = state.report(msg, now);
            state.record_duration(now.elapsed());
            result.map(Response::new)
        })
        .await
        .map_err(|_| Status::internal("planner task failed"))?
    }
    async fn status(&self, _: Request<rpc::Empty>) -> Result<Response<rpc::FleetStatus>, Status> {
        let shared = self.state.clone();
        let permits = self.permits.clone();
        tokio::task::spawn_blocking(move || {
            let mut state = shared
                .lock()
                .map_err(|_| Status::internal("coordinator state unavailable"))?;
            let mut status = state.status(Instant::now());
            permits.snapshot(&mut status);
            Ok(Response::new(status))
        })
        .await
        .map_err(|_| Status::internal("status task failed"))?
    }
}

pub async fn serve(config: Config, stop: CancellationToken) -> Result<()> {
    config.validate()?;
    let settings = config
        .cluster
        .as_ref()
        .context("missing cluster settings")?;
    let (uri, listen) = settings.address()?;
    let secure = uri.scheme_str() == Some("https");
    let expected = bearer(secure)?;
    let mut server = Server::builder()
        .accept_http1(true)
        .concurrency_limit_per_connection(4);
    if secure {
        let cert = env::var_os("STRATUM_CLUSTER_CERT")
            .context("coordinator requires STRATUM_CLUSTER_CERT")?;
        let key = env::var_os("STRATUM_CLUSTER_KEY")
            .context("coordinator requires STRATUM_CLUSTER_KEY")?;
        let identity = Identity::from_pem(
            fs::read(cert).context("reading cluster certificate")?,
            fs::read(key).context("reading cluster key")?,
        );
        server = server.tls_config(ServerTlsConfig::new().identity(identity))?;
    }
    let period = Duration::from_secs(config.balance_interval_secs);
    let grants = permits::Authority::new(config.clone());
    let fleet = Arc::new(Mutex::new(Fleet::new(config, Instant::now())));
    let svc = FleetControlServer::new(Service {
        permits: grants.clone(),
        state: fleet.clone(),
        slots: Arc::new(Semaphore::new(1)),
        period,
    })
    .max_decoding_message_size(MAX_TELEMETRY_BYTES);
    let metrics_auth = expected.clone();
    let guarded = InterceptedService::new(svc, move |r: Request<()>| {
        if let Some(token) = &expected
            && !r
                .metadata()
                .get("authorization")
                .is_some_and(|v| bool::from(token.as_encoded_bytes().ct_eq(v.as_encoded_bytes())))
        {
            return Err(Status::unauthenticated("invalid cluster credentials"));
        }
        Ok(r)
    });
    let routes = crate::metrics::routes(
        tonic::service::Routes::new(guarded),
        metrics_auth,
        move || {
            let mut status = fleet.lock().unwrap().status(Instant::now());
            grants.snapshot(&mut status);
            crate::metrics::fleet(&status)
        },
    );
    tracing::info!(%listen,lease_secs=period.as_secs()*3,"fleet coordinator ready");
    server
        .layer(tower::limit::GlobalConcurrencyLimitLayer::new(8))
        .add_routes(routes)
        .serve_with_shutdown(listen, stop.cancelled_owned())
        .await?;
    Ok(())
}

pub(crate) use permits::admit_dial;
