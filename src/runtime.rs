use std::{io::ErrorKind, sync::Arc, time::Duration};

use anyhow::{Context, Result, bail};
use tokio::{net::TcpListener, task::JoinSet};
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;

use crate::{
    config::{Config, Protocol},
    control::{Control, MAX_TELEMETRY_BYTES},
    rpc::relay_control_server::RelayControlServer,
    session,
    state::Registry,
    sv2,
};

pub async fn serve(config: Config, shutdown: CancellationToken) -> Result<()> {
    config.validate()?;
    let identity = config.sv2_identity()?.map(Arc::new);
    // Bind every endpoint before accepting the first miner.
    let control = TcpListener::bind(config.control)
        .await
        .context("binding gRPC control")?;
    let mut listeners = Vec::new();
    for inlet in &config.inlets {
        let socket = TcpListener::bind(inlet.listen)
            .await
            .with_context(|| format!("binding inlet {}", inlet.name))?;
        let pool = config
            .pool_index(&inlet.initial_pool)
            .context("unknown initial pool")?;
        let native = if inlet.protocol == Protocol::V2 {
            identity.clone()
        } else {
            None
        };
        listeners.push((socket, inlet.name.clone(), pool, native));
    }
    let registry = Registry::new(config);
    let mut services = JoinSet::new();
    let stop = shutdown.child_token();
    if registry.config.cluster.is_some() {
        services.spawn(crate::admission::watch(
            registry.config.clone(),
            stop.clone(),
        ));
        services.spawn(crate::cluster::report_loop(registry.clone(), stop.clone()));
    }
    for (listener, source, pool, native) in listeners {
        tracing::info!(%source, address=%listener.local_addr()?, initial_pool=%registry.config.pools[pool].name, "Stratum inlet ready");
        services.spawn(accept_miners(
            listener,
            source,
            pool,
            native,
            registry.clone(),
            stop.clone(),
        ));
    }
    tracing::info!(address=%control.local_addr()?, "gRPC control ready");
    let control_stop = stop.clone();
    services.spawn(async move {
        let source = registry.clone();
        let service = RelayControlServer::new(Control(registry))
            .max_decoding_message_size(4096)
            .max_encoding_message_size(MAX_TELEMETRY_BYTES);
        let routes =
            crate::metrics::routes(tonic::service::Routes::new(service), None, move || {
                crate::metrics::relay(&source.snapshot())
            });
        tonic::transport::Server::builder()
            .accept_http1(true)
            .concurrency_limit_per_connection(8)
            .add_routes(routes)
            .serve_with_incoming_shutdown(
                TcpListenerStream::new(control),
                control_stop.cancelled_owned(),
            )
            .await
            .context("serving gRPC control")
    });
    let outcome = tokio::select! {
        _ = shutdown.cancelled() => Ok(()),
        result = services.join_next() => match result {
            Some(Ok(Err(e))) => Err(e),
            Some(Err(e)) => Err(e.into()),
            _ if shutdown.is_cancelled() => Ok(()),
            _ => Err(anyhow::anyhow!("listener stopped unexpectedly")),
        },
    };
    stop.cancel();
    if tokio::time::timeout(Duration::from_secs(3), async {
        while services.join_next().await.is_some() {}
    })
    .await
    .is_err()
    {
        services.shutdown().await;
    }
    outcome
}

async fn accept_miners(
    listener: TcpListener,
    source: String,
    pool: usize,
    native: Option<Arc<[u8; 32]>>,
    registry: Arc<Registry>,
    stop: CancellationToken,
) -> Result<()> {
    let mut sessions = JoinSet::new();
    loop {
        tokio::select! {
            _ = stop.cancelled() => break,
            Some(result) = sessions.join_next(), if !sessions.is_empty() => {
                if let Err(error) = result { tracing::error!(%error, "session task failed"); }
            }
            result = listener.accept() => match result {
                Ok((miner, _)) => {
                    let Some(ctx) = registry.register(&source, pool) else {
                        tracing::warn!(%source, "session limit reached");
                        continue;
                    };
                    let session_id = ctx.id;
                    let identity = native.clone();
                    sessions.spawn(async move {
                        let result = match identity {
                            Some(secret) => sv2::native(miner, ctx, &secret).await,
                            None => session::run(miner, ctx).await,
                        };
                        if let Err(error) = result {
                            tracing::debug!(session=session_id, %error, "session ended");
                        }
                    });
                }
                Err(error) if matches!(error.kind(), ErrorKind::ConnectionAborted | ErrorKind::Interrupted) => continue,
                Err(error) if error.raw_os_error().is_some() => {
                    tracing::warn!(%error, %source, "accept failed");
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                Err(error) => bail!("accept on {source}: {error}"),
            },
        }
    }
    sessions.shutdown().await;
    Ok(())
}
