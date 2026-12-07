//! Operator API and server-rendered console for the local ledger owner.
use std::{
    collections::BTreeMap,
    fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path as Param, Request, State},
    http::{StatusCode, header},
    middleware::{self, Next},
    response::{Html, IntoResponse, Response},
    routing::{get, post},
};
use bitcoin::hashes::{Hash, sha256};
use serde::Deserialize;
use serde_json::{Value, json};
use subtle::ConstantTimeEq;
use tokio::sync::Semaphore;

use super::{
    Policy, Receipt, Store, Transaction,
    anchor::Anchor,
    payout::{Order, Status},
    ui, wal,
    wallet::{self, Wallet},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Settings {
    listen: SocketAddr,
    journal: PathBuf,
    operator_token_file: PathBuf,
    metrics_token_file: Option<PathBuf>,
    pub network: String,
    pub min_payout_sats: u64,
    #[serde(default)]
    pub addresses: BTreeMap<String, String>,
    wallet: Option<Wallet>,
    reconcile_interval_secs: Option<u64>,
    #[serde(default)]
    sources: BTreeMap<String, PathBuf>,
}

fn read_secret(path: &Path) -> Result<[u8; 32]> {
    let source = fs::read_to_string(path)
        .with_context(|| format!("reading credential {}", path.display()))?;
    let token = source.trim();
    ensure!(
        (32..=512).contains(&token.len()) && token.bytes().all(|c| c.is_ascii_graphic()),
        "API token must be 32..512 printable non-space ASCII bytes"
    );
    Ok(sha256::Hash::hash(token.as_bytes()).to_byte_array())
}

#[derive(Clone)]
struct App {
    cfg: Arc<Settings>,
    store: Arc<Mutex<Store>>,
    operator: [u8; 32],
    reader: Option<[u8; 32]>,
    wallet_errors: Arc<AtomicU64>,
    sources: Arc<BTreeMap<String, [u8; 32]>>,
    slots: Arc<Semaphore>,
    wallet_slot: Arc<Semaphore>,
    anchor: Option<Arc<Mutex<Anchor>>>,
}

type Reply = std::result::Result<Json<Value>, ApiError>;
struct ApiError(StatusCode, String);
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(json!({"error":self.1}))).into_response()
    }
}
impl From<anyhow::Error> for ApiError {
    fn from(e: anyhow::Error) -> Self {
        if e.chain().any(|cause| cause.is::<std::io::Error>())
            || e.to_string().contains("journal I/O outcome unknown")
        {
            tracing::error!(error=%e,"journal or local service unavailable");
            return Self(
                StatusCode::SERVICE_UNAVAILABLE,
                "Хранилище или сервис временно недоступны".into(),
            );
        }
        Self(StatusCode::CONFLICT, e.to_string())
    }
}
impl App {
    async fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Store) -> Result<T> + Send + 'static,
    ) -> std::result::Result<T, ApiError> {
        let permit = self.slots.clone().try_acquire_owned().map_err(|_| {
            ApiError(
                StatusCode::SERVICE_UNAVAILABLE,
                "Сервис занят, повторите запрос".into(),
            )
        })?;
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || {
            let _slot = permit;
            let mut store = store
                .lock()
                .map_err(|_| anyhow::anyhow!("FPPS owner stopped"))?;
            store.wal.ready()?;
            f(&mut store)
        })
        .await
        .map_err(|_| {
            ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Ошибка владельца журнала".into(),
            )
        })?
        .map_err(ApiError::from)
    }
}
fn digest(req: &Request) -> Option<[u8; 32]> {
    let t = req
        .headers()
        .get(header::AUTHORIZATION)?
        .to_str()
        .ok()?
        .strip_prefix("Bearer ")?;
    Some(sha256::Hash::hash(t.as_bytes()).to_byte_array())
}
async fn authorize(State(app): State<App>, req: Request, next: Next) -> Response {
    if !digest(&req).is_some_and(|s| bool::from(s.ct_eq(&app.operator))) {
        return ApiError(StatusCode::UNAUTHORIZED, "Требуется токен оператора".into())
            .into_response();
    }
    next.run(req).await
}
async fn headers(req: Request, next: Next) -> Response {
    let mut res = next.run(req).await;
    for (name, value) in [
        ("cache-control", "no-store"),
        ("referrer-policy", "no-referrer"),
        ("x-content-type-options", "nosniff"),
        (
            "content-security-policy",
            "default-src 'self'; style-src 'self'; script-src 'self'; connect-src 'self'; img-src 'self' data:; frame-ancestors 'none'; base-uri 'none'; form-action 'self'",
        ),
    ] {
        res.headers_mut().insert(
            axum::http::HeaderName::from_static(name),
            axum::http::HeaderValue::from_static(value),
        );
    }
    res
}

async fn overview(State(app): State<App>) -> Reply {
    let cfg = app.cfg.clone();
    app.run(move |s| {
        let accounts = s
            .ledger
            .balances
            .iter()
            .map(|(a, balance)| balance.public(a, cfg.addresses.get(a)))
            .collect::<Result<Vec<_>>>()?;
        let payouts: Vec<_> = s.ledger.payments.values().map(|p| p.public()).collect();
        let days: Vec<_> = s.ledger.closed.iter().rev().map(|(day, (_, statement))| {
            let total: u128 = statement.accounts.values().map(|a| u128::from(a.net_sats)).sum();
            json!({"day": day, "accounts": statement.accounts.len(), "net_sats": total.to_string()})
        }).collect();
        Ok(Json(json!({
            "network": cfg.network, "wallet_enabled": cfg.wallet.is_some(),
            "manual_share_import": cfg.sources.is_empty(),
            "min_payout_sats": cfg.min_payout_sats.to_string(), "accounts": accounts,
            "payouts": payouts, "days": days, "unresolved_shares": s.ledger.unresolved,
            "sources": s.ledger.source_positions
        })))
    })
    .await
}
async fn metrics(State(app): State<App>, req: Request) -> std::result::Result<Response, ApiError> {
    let allowed = app
        .reader
        .zip(digest(&req))
        .is_some_and(|(reader, key)| bool::from(reader.ct_eq(&key)));
    if !allowed {
        return Err(ApiError(
            StatusCode::UNAUTHORIZED,
            "Требуется токен мониторинга".into(),
        ));
    }
    let errors = app.wallet_errors.load(Ordering::Relaxed);
    let body = app.run(move |s| {
        let unresolved = s.ledger.unresolved;
        let review = s.ledger.review;
        Ok(format!(concat!(
            "# TYPE stratum_fpps_unresolved_shares gauge\nstratum_fpps_unresolved_shares {}\n",
            "# TYPE stratum_fpps_payments_in_review gauge\nstratum_fpps_payments_in_review {}\n",
            "# TYPE stratum_fpps_wallet_errors_total counter\nstratum_fpps_wallet_errors_total {}\n"
        ), unresolved, review, errors))
    }).await?;
    Ok(([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], body).into_response())
}

async fn shares(State(app): State<App>, Json(rows): Json<Vec<Receipt>>) -> Reply {
    let manual = app.sources.is_empty();
    app.run(move |s| {
        ensure!(manual, "use the authenticated sequenced source endpoint");
        Ok(Json(json!({"changed":s.ingest(rows)?})))
    })
    .await
}
async fn settle(State(app): State<App>, Json(policy): Json<Policy>) -> Reply {
    app.run(move |s| Ok(Json(serde_json::to_value(s.settle(policy)?)?)))
        .await
}
async fn queue(State(app): State<App>, Json(order): Json<Order>) -> Reply {
    let cfg = app.cfg.clone();
    app.run(move |s| s.queue(order, &cfg).map(Json)).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
    expected_state: Status,
}

async fn cancel(State(app): State<App>, Param(id): Param<String>, Json(step): Json<Step>) -> Reply {
    app.run(move |s| {
        ensure!(
            step.expected_state == Status::Queued,
            "only queued payouts may be cancelled"
        );
        s.cancel(&id).map(Json)
    })
    .await
}

fn check_wallet_step(
    s: &Store,
    id: &str,
    expected_state: Status,
    cfg: &Settings,
) -> Result<super::payout::Payment> {
    let p = s.payment(id)?;
    ensure!(
        p.state == expected_state,
        "payout state changed; refresh before retry"
    );
    ensure!(p.network == cfg.network, "payout network mismatch");
    if matches!(p.state, Status::Queued | Status::Prepared) {
        ensure!(
            cfg.addresses.get(&p.order.account) == Some(&p.order.address),
            "destination is no longer authorized"
        );
    }
    if p.state == Status::Queued {
        ensure!(
            !s.ledger
                .payments
                .values()
                .any(|other| other.state == Status::Prepared),
            "broadcast the existing prepared payout first"
        );
    }
    Ok(p)
}

async fn process(
    State(app): State<App>,
    Param(id): Param<String>,
    Json(step): Json<Step>,
) -> Reply {
    wallet_step(&app, id, step.expected_state, false).await
}

async fn wallet_step(app: &App, id: String, expected_state: Status, observe_only: bool) -> Reply {
    let wallet = app.cfg.wallet.clone().ok_or_else(|| {
        ApiError(
            StatusCode::SERVICE_UNAVAILABLE,
            "Кошелёк не настроен".into(),
        )
    })?;
    let gate = app.wallet_slot.clone().try_acquire_owned().map_err(|_| {
        ApiError(
            StatusCode::CONFLICT,
            "Кошелёк выполняет другую операцию".into(),
        )
    })?;
    let store = app.store.clone();
    let cfg = app.cfg.clone();
    let errors = app.wallet_errors.clone();
    let anchor = app.anchor.clone();
    tokio::task::spawn_blocking(move || -> Reply {
        // Keep ownership even when the HTTP client disappears during signing or broadcast.
        let _gate = gate;
        let mut p = {
            let s = store
                .lock()
                .map_err(|_| anyhow::anyhow!("ledger unavailable"))?;
            s.wal.ready()?;
            check_wallet_step(&s, &id, expected_state, &cfg)?
        };
        if !observe_only && p.state == Status::Prepared {
            anchor.as_ref().context("wallet checkpoint unavailable")?.lock()
                .map_err(|_| anyhow::anyhow!("wallet checkpoint unavailable"))?.authorize(&p)?;
        }
        let result = if observe_only { wallet.reconcile(&mut p) } else { wallet.advance(&mut p) };
        result.map_err(|e| {
                errors.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(payout_id = %id, error = %e, "payout wallet step failed");
                ApiError(StatusCode::BAD_GATEWAY, e.to_string())
            })?;
        let mut s = store
            .lock()
            .map_err(|_| anyhow::anyhow!("ledger unavailable"))?;
        s.wal.ready()?;
        if s.payment(&id)?.state != expected_state {
            return Err(ApiError(
                StatusCode::CONFLICT,
                "payout changed while wallet was working".into(),
            ));
        }
        if expected_state != p.state {
            s.commit(Transaction::Payment(p.clone()))?;
            tracing::info!(payout_id = %id, previous = ?expected_state, state = ?p.state, "payout transition committed");
        }
        Ok(Json(p.public()))
    })
    .await
    .map_err(|_| {
        ApiError(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Ошибка обработки выплаты".into(),
        )
    })?
}

// Bound the number of Core checks in each round. Walk the journal's ID index using a
// cursor so retries and growing histories cannot starve the same tail entry forever.
async fn observe_wallet(app: App, period: std::time::Duration) {
    use std::ops::Bound::{Excluded, Unbounded};
    let mut cursor = String::new();
    loop {
        tokio::time::sleep(period).await;
        let after = cursor.clone();
        let chunk = app
            .run(move |s| {
                let mut rows = vec![];
                let mut last = String::new();
                for (id, p) in s
                    .ledger
                    .payments
                    .range((Excluded(after), Unbounded))
                    .take(256)
                {
                    last.clone_from(id);
                    if p.state.observable() {
                        rows.push((id.clone(), p.state));
                        if rows.len() == 16 {
                            break;
                        }
                    }
                }
                Ok((rows, last))
            })
            .await;
        let Ok((rows, last)) = chunk else { continue };
        cursor = last;
        for (id, state) in rows {
            let _ = wallet_step(&app, id, state, true).await;
        }
    }
}

async fn source(State(app): State<App>, Param(id): Param<String>, req: Request) -> Reply {
    let auth = app
        .sources
        .get(&id)
        .zip(digest(&req))
        .is_some_and(|(expected, actual)| bool::from(expected.ct_eq(&actual)));
    if !auth {
        return Err(ApiError(
            StatusCode::UNAUTHORIZED,
            "Требуется токен источника".into(),
        ));
    }
    use axum::extract::FromRequest;
    let Json(batch) = Json::<super::source::Batch>::from_request(req, &app)
        .await
        .map_err(|e| ApiError(e.status(), e.body_text()))?;
    app.run(move |s| s.source_batch(id, batch).map(Json)).await
}

pub async fn serve(path: &Path, initialize: bool) -> Result<()> {
    let mut cfg: Settings = toml::from_str(&fs::read_to_string(path)?)?;
    ensure!(
        cfg.listen.ip().is_loopback(),
        "bind the payout console to loopback; terminate TLS at the gateway"
    );
    wallet::network(&cfg.network)?;
    ensure!(cfg.min_payout_sats > 0, "min_payout_sats must be positive");
    for dest in cfg.addresses.values() {
        wallet::address(dest, &cfg.network)?;
    }
    if let Some(w) = &cfg.wallet {
        w.validate()?;
    }
    let base = path.parent().unwrap_or(Path::new("."));
    cfg.journal = base.join(&cfg.journal);
    let operator = read_secret(&base.join(&cfg.operator_token_file))?;
    let reader = cfg
        .metrics_token_file
        .as_ref()
        .map(|p| read_secret(&base.join(p)))
        .transpose()?;
    ensure!(
        reader != Some(operator),
        "metrics require a separate read-only credential"
    );
    let mut tokens = BTreeMap::new();
    for (id, file) in &cfg.sources {
        ensure!(super::source::valid_id(id), "invalid source name");
        let key = read_secret(&base.join(file))?;
        ensure!(
            operator != key && reader != Some(key) && !tokens.values().any(|v| v == &key),
            "each source and operator need distinct credentials"
        );
        tokens.insert(id.clone(), key);
    }
    let mut store = Store::open(&cfg.journal, initialize)
        .context("opening provisioned payout journal (use payouts-init only for provisioning)")?;
    if initialize && store.ledger.owner.is_none() {
        store.commit(Transaction::Owner(hex::encode(rand::random::<[u8; 32]>())))?;
    }
    ensure!(
        store.ledger.owner.is_some(),
        "provision the journal once using payouts-init"
    );
    store.configure_sources(tokens.keys().cloned().collect())?;
    ensure!(
        store
            .ledger
            .payments
            .values()
            .all(|p| p.network == cfg.network),
        "journal contains payouts for a different Bitcoin network"
    );
    for p in store
        .ledger
        .payments
        .values()
        .filter(|p| p.state == Status::Prepared)
    {
        ensure!(
            cfg.addresses.get(&p.order.account) == Some(&p.order.address),
            "signed payout {} is pending; restore its approved destination before rotating addresses",
            p.order.id
        );
    }
    let anchor = if let Some(w) = &cfg.wallet {
        w.check_history(&cfg.network, &store.ledger)?;
        Some(Arc::new(Mutex::new(Anchor::open(
            w,
            &cfg.network,
            &store.ledger,
            initialize,
        )?)))
    } else {
        None
    };
    let interval = cfg.reconcile_interval_secs.unwrap_or(60);
    ensure!(
        (1..=86400).contains(&interval),
        "invalid wallet reconciliation interval"
    );
    if initialize {
        tracing::info!("payout journal provisioned");
        return Ok(());
    }
    let listener = tokio::net::TcpListener::bind(cfg.listen).await?;
    let app = App {
        cfg: Arc::new(cfg),
        store: Arc::new(Mutex::new(store)),
        operator,
        reader,
        wallet_errors: Arc::new(AtomicU64::new(0)),
        sources: Arc::new(tokens),
        slots: Arc::new(Semaphore::new(32)),
        wallet_slot: Arc::new(Semaphore::new(1)),
        anchor,
    };
    let api = Router::new()
        .route("/api/overview", get(overview))
        .route("/api/shares", post(shares))
        .route("/api/settlements", post(settle))
        .route("/api/payouts", post(queue))
        .route("/api/payouts/{id}/cancel", post(cancel))
        .route("/api/payouts/{id}/process", post(process))
        .layer(middleware::from_fn_with_state(app.clone(), authorize));
    let observer = app.cfg.wallet.as_ref().map(|_| {
        tokio::spawn(observe_wallet(
            app.clone(),
            std::time::Duration::from_secs(interval),
        ))
    });
    let router = Router::new()
        .merge(api)
        .route("/metrics", get(metrics))
        .route("/api/sources/{id}", post(source))
        .route("/", get(|| async { Html(ui::page()) }))
        .route(
            "/ui.css",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "text/css; charset=utf-8")],
                    include_str!("ui.css"),
                )
            }),
        )
        .route(
            "/ui.js",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "text/javascript; charset=utf-8")],
                    include_str!("ui.js"),
                )
            }),
        )
        .layer(DefaultBodyLimit::max(wal::MAX_FRAME))
        .layer(middleware::from_fn(headers))
        .with_state(app);
    tracing::info!(address=%listener.local_addr()?, "FPPS payout console listening");
    let serving = axum::serve(listener, router)
        .with_graceful_shutdown(shutdown())
        .await;
    if let Some(task) = observer {
        task.abort();
        let _ = task.await;
    }
    serving?;
    Ok(())
}
async fn shutdown() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("install SIGTERM handler");
        tokio::select! { _=term.recv()=>(), _=tokio::signal::ctrl_c()=>() }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
