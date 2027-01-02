use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use chrono::Utc;
use dispatch_core::ServerConfig;
use dispatch_server::auth::{SessionStore, WorkerTokenStore};
use dispatch_server::db;
use dispatch_server::linear_subscriptions::build_safe_env_filter;
use dispatch_server::{AppState, build_router};
use tokio::net::TcpListener;

const AUTH_PURGE_INTERVAL: Duration = Duration::from_secs(3600);

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();

    tracing_subscriber::fmt()
        .with_env_filter(build_safe_env_filter(
            std::env::var("RUST_LOG").ok().as_deref(),
            "info,dispatch_server=debug",
        ))
        .init();

    let config = ServerConfig::from_env().context("failed to load Dispatch server config")?;
    let bind_addr = config.bind_addr;
    let providers = dispatch_server::owner::ProviderSetupService::try_from_env()
        .context("failed to initialize runtime provider setup service and secret master key")?;

    let mut purge_handle = None;
    let state = if let Some(database_url) = config.database_url.as_deref() {
        let pool = db::connect_pool(database_url)
            .await
            .context("failed to connect to PostgreSQL")?;
        db::run_migrations(&pool)
            .await
            .context("failed to run PostgreSQL migrations")?;
        tracing::info!("PostgreSQL connected and migrations applied");

        let sessions = db::PostgresSessionStore::new(pool.clone());
        let worker_tokens = db::PostgresWorkerTokenStore::new(pool.clone());
        purge_handle = Some(tokio::spawn(async move {
            let mut interval = tokio::time::interval(AUTH_PURGE_INTERVAL);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let now = Utc::now();
                if let Err(err) = sessions.purge_expired(now).await {
                    tracing::warn!(error = %err, "failed to purge expired owner sessions");
                }
                if let Err(err) = worker_tokens.purge_expired(now).await {
                    tracing::warn!(error = %err, "failed to purge expired worker tokens");
                }
            }
        }));

        let state =
            AppState::with_postgres(Arc::new(config), pool).with_provider_setup_service(providers);
        match state
            .providers
            .hydrate_all(&state.owner, &state.chat_runtime)
            .await
        {
            Ok(0) => {}
            Ok(hydrated) => {
                tracing::info!(
                    hydrated,
                    "hydrated persisted runtime provider configurations"
                );
            }
            Err(err) => {
                tracing::warn!(
                    error = ?err,
                    "failed to hydrate persisted runtime provider configurations during startup"
                );
            }
        }
        match state
            .chat_runtime
            .recover_stale_turns(&state.owner, &state.auth, &state.ai_chat)
            .await
        {
            Ok(0) => {}
            Ok(recovered) => {
                tracing::info!(recovered, "recovered stale chat turns after startup");
            }
            Err(err) => {
                tracing::warn!(
                    error = ?err,
                    "failed to recover stale chat turns during startup"
                );
            }
        }
        match state
            .comms_runtime
            .recover_stale_turns(
                &state.owner,
                &state.auth,
                &state.ai_chat,
                &state.chat_runtime,
                &state.hosts,
            )
            .await
        {
            Ok(0) => {}
            Ok(recovered) => {
                tracing::info!(recovered, "recovered stale comms turns after startup");
            }
            Err(err) => {
                tracing::warn!(
                    error = ?err,
                    "failed to recover stale comms turns during startup"
                );
            }
        }
        state
    } else {
        tracing::warn!(
            "DATABASE_URL is not configured; using in-memory session and worker token stores"
        );
        AppState::new(config).with_provider_setup_service(providers)
    };

    let providers_for_shutdown = state.providers.clone();
    let hosts_for_shutdown = state.hosts.clone();
    let chat_runtime_for_shutdown = state.chat_runtime.clone();
    let comms_runtime_for_shutdown = state.comms_runtime.clone();
    let router = build_router(state).context("failed to initialize Dispatch HTTP router")?;

    let listener = TcpListener::bind(bind_addr)
        .await
        .with_context(|| format!("failed to bind {bind_addr}"))?;

    tracing::info!(%bind_addr, "dispatch-server listening");

    let serve_result = axum::serve(
        listener,
        router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown_signal())
    .await
    .context("dispatch-server terminated with error");

    comms_runtime_for_shutdown.shutdown();
    chat_runtime_for_shutdown.shutdown();
    hosts_for_shutdown.shutdown_all().await;
    providers_for_shutdown.shutdown_all().await;

    if let Some(handle) = purge_handle {
        handle.abort();
    }

    serve_result
}

async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(err) = tokio::signal::ctrl_c().await {
            tracing::error!(error = %err, "failed to listen for SIGINT");
            std::future::pending::<()>().await;
        }
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut stream) => {
                stream.recv().await;
            }
            Err(err) => {
                tracing::error!(error = %err, "failed to listen for SIGTERM");
                std::future::pending::<()>().await;
            }
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => tracing::info!("SIGINT received, shutting down gracefully"),
        () = terminate => tracing::info!("SIGTERM received, shutting down gracefully"),
    }
}
