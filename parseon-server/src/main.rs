mod api;
mod config;
mod error;
mod manifest_cli;
mod metrics;

#[cfg(all(feature = "postgres-storage", feature = "mongodb-storage"))]
compile_error!("enable exactly one of `postgres-storage` or `mongodb-storage`");
#[cfg(not(any(feature = "postgres-storage", feature = "mongodb-storage")))]
compile_error!("enable exactly one of `postgres-storage` or `mongodb-storage`");

use std::sync::Arc;

use parseon_core::ports::ChainRepository;
#[cfg(not(feature = "webhook-sink"))]
use parseon_core::ports::NoopSink;
use parseon_core::ports::Sink;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let config = match config::Config::load()? {
        config::Invocation::Server(server) => *server,
        config::Invocation::Manifest(command) => return command.run().await,
    };
    serve(config).await
}

async fn serve(config: config::Config) -> anyhow::Result<()> {
    let access = Arc::new(api::access::Access::new(&config.management, config.server.http_listen)?);
    let etherscan = config.etherscan.build()?;

    init_logging(&config.server.rust_log);
    tracing::info!("starting parseon");

    #[cfg(feature = "postgres-storage")]
    let storage = parseon_postgres::PostgresStorage::new(
        parseon_postgres::pool::connect(&config.storage.storage_url).await?,
    );
    #[cfg(feature = "mongodb-storage")]
    let storage = parseon_mongodb::MongoStorage::connect(
        &config.storage.storage_url,
        &config.storage.storage_database,
    )
    .await?;
    #[cfg(feature = "webhook-sink")]
    let delivery_config = parseon_core::ports::sink::OutboxConfig::new(
        &config.webhook.url,
        config.webhook.retention_bytes,
    )?;
    #[cfg(feature = "webhook-sink")]
    let storage = storage.with_outbox(delivery_config);
    let storage = Arc::new(storage);
    let registered_chains = storage.list_registered_chains().await?;
    let cancel = CancellationToken::new();
    #[cfg(feature = "webhook-sink")]
    let (dispatcher, delivery_handle) = parseon_webhook_sink::WebhookSink::start(
        config.webhook.url,
        config.webhook.secret,
        delivery_config.destination,
        config.webhook.concurrency,
        storage.clone(),
        cancel.clone(),
    )?;
    #[cfg(feature = "webhook-sink")]
    let sink: Arc<dyn Sink> = Arc::new(dispatcher);
    #[cfg(not(feature = "webhook-sink"))]
    let sink: Arc<dyn Sink> = Arc::new(NoopSink);

    let supervisor_config = parseon_core::supervisor::SupervisorConfig {
        max_commit_rows: config.indexing.max_commit_rows,
        prepared_bytes: config.indexing.prepared_bytes,
        batch_size: config.indexing.default_batch_size,
        poll_interval: config.indexing.poll_interval,
        block_concurrency: config.indexing.block_concurrency,
        storage_write_concurrency: config.indexing.storage_write_concurrency,
    };
    let telemetry = Arc::new(metrics::Metrics::default());
    let source_factory = Arc::new(parseon_rpc::JsonRpcBlockSourceFactory::new(
        parseon_rpc::RpcConfig {
            etherscan,
            credit_count_header: config.rpc.credit_count_header.clone(),
            sqd_archive: config.rpc.sqd_archive,
            sqd_overlap: config.rpc.sqd_overlap_blocks,
            request_concurrency: config.rpc.request_concurrency,
            batch_size: config.rpc.batch_size,
        },
        telemetry.clone(),
    ));
    let source_factory = Arc::new(api::access::AllowedRpcSources {
        factory: source_factory,
        origins: config.management.rpc_allowed_origins,
    });
    let runtime_status = parseon_core::status::RuntimeStatus::default();

    let supervisor = parseon_core::supervisor::Supervisor::new(
        supervisor_config,
        registered_chains,
        parseon_core::supervisor::SupervisorDependencies {
            storage: storage.clone(),
            sink: sink.clone(),
            source_factory: source_factory.clone(),
            cache_factory: Arc::new(parseon_memory_cache::MemoryBlockCacheFactory::new(
                config.indexing.block_cache_size,
                config.indexing.block_cache_bytes,
            )),
            statuses: runtime_status.clone(),
            telemetry: telemetry.clone(),
        },
    );

    let chains = parseon_core::services::ChainService::new(
        storage.clone(),
        source_factory.clone(),
        supervisor.handle(),
    );
    #[cfg(feature = "webhook-sink")]
    let outbox = storage.clone();
    let monitors = parseon_core::services::MonitorService::new(storage, source_factory);
    let listener = tokio::net::TcpListener::bind(&config.server.http_listen).await?;
    tracing::info!(listen = %config.server.http_listen, "http API listening");

    let supervisor_handle = tokio::spawn(supervisor.run(cancel.clone()));

    let state = api::AppState::new(chains, monitors, runtime_status, telemetry);
    #[cfg(feature = "webhook-sink")]
    let state = state.with_deliveries(outbox, delivery_config.destination);
    let app = api::router(state, access);
    let server_handle = tokio::spawn(run_http(listener, app, cancel.clone()));

    await_shutdown(supervisor_handle, server_handle, &cancel).await;
    #[cfg(feature = "webhook-sink")]
    delivery_handle.await?;
    tracing::info!("bye");
    Ok(())
}

async fn run_http(listener: tokio::net::TcpListener, app: axum::Router, cancel: CancellationToken) {
    if let Err(error) =
        axum::serve(listener, app).with_graceful_shutdown(cancel.cancelled_owned()).await
    {
        tracing::error!(%error, "HTTP server exited");
    }
}

fn init_logging(filter: &str) {
    drop(
        tracing_subscriber::fmt()
            .with_env_filter(
                tracing_subscriber::EnvFilter::try_from_default_env()
                    .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(filter)),
            )
            .try_init(),
    );
}

async fn await_shutdown(
    mut supervisor_handle: JoinHandle<()>,
    mut server_handle: JoinHandle<()>,
    cancel: &CancellationToken,
) {
    let mut supervisor_done = false;
    let mut server_done = false;
    tokio::select! {
        () = shutdown_signal() => {}
        result = &mut supervisor_handle => {
            supervisor_done = true;
            tracing::warn!(?result, "supervisor exited before shutdown");
        }
        result = &mut server_handle => {
            server_done = true;
            tracing::warn!(?result, "HTTP server exited before shutdown");
        }
    }

    tracing::info!("shutting down");
    cancel.cancel();
    let drain = async {
        if !supervisor_done && let Err(error) = (&mut supervisor_handle).await {
            tracing::error!(%error, "supervisor failed during shutdown");
        }
        if !server_done && let Err(error) = (&mut server_handle).await {
            tracing::error!(%error, "HTTP server failed during shutdown");
        }
    };
    if tokio::time::timeout(std::time::Duration::from_secs(30), drain).await.is_err() {
        tracing::warn!("shutdown deadline reached");
        server_handle.abort();
        supervisor_handle.abort();
    }
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("install SIGTERM listener");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        drop(tokio::signal::ctrl_c().await);
    }
}
