//! Deterministic loopback E2E server built strictly on `dispatch-server`'s public APIs.
//!
//! Spawns three isolated loopback HTTP listeners:
//! 1. **App Server** (`app_url`): real `dispatch_server::build_router` backed by hot-swappable
//!    in-memory state and gated scripted harness providers.
//! 2. **Loopback OIDC IdP** (`idp_url`): real discovery, JWKS, PKCE S256 `/authorize` & `/token`
//!    signing EdDSA ID tokens with a control-plane toggleable subject.
//! 3. **Private Control Plane** (`control_url`): reset, named synchronization gates, compact mode,
//!    OIDC subject override, harness call inspection, and worker question seeding.

pub mod control;
pub mod harness;
pub mod oidc_idp;
pub mod seed;

use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use anyhow::Context;
use axum::Router;
use axum::extract::Request;
use dispatch_core::{RuntimeKind, ServerConfig};
use dispatch_server::auth::{
    AuthPolicy, AuthService, InMemorySessionStore, InMemoryWorkerTokenStore, system_clock,
};
use dispatch_server::owner::{InMemoryOwnerBackend, ProviderSetupService};
use dispatch_server::runtime::{HarnessProvider, HarnessProviderRegistry};
use dispatch_server::worker::InMemoryWorkerBackend;
use dispatch_server::{AppState, build_router};
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio::sync::{RwLock, watch};
use tower::ServiceExt as _;

use crate::control::{ControlState, start_control_plane};
use crate::harness::{HarnessController, ScriptedHarnessProvider};
use crate::oidc_idp::{DEFAULT_OIDC_SUBJECT, LoopbackOidcIdp};
use crate::seed::seed_baseline_workspace;

pub const DEFAULT_WEB_ORIGIN: &str = "http://localhost:4173";
pub const DEFAULT_OIDC_CLIENT_ID: &str = "dispatch-e2e";

/// Configuration for launching a [`E2eServerHandle`].
#[derive(Debug, Clone)]
pub struct E2eServerConfig {
    pub web_origin: String,
    pub app_port: u16,
    pub oidc_redirect_uri: Option<String>,
    pub allowed_subject: String,
}

impl Default for E2eServerConfig {
    fn default() -> Self {
        Self {
            web_origin: DEFAULT_WEB_ORIGIN.to_string(),
            app_port: 0,
            oidc_redirect_uri: None,
            allowed_subject: DEFAULT_OIDC_SUBJECT.to_string(),
        }
    }
}

/// Readiness payload printed as a single JSON line to stdout on startup.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct E2eReadinessInfo {
    pub app_url: String,
    pub idp_url: String,
    pub control_url: String,
}

/// Active application state swapped atomically on `POST /__e2e/reset`.
///
/// Each `ActiveApp` owns its own isolated [`HarnessController`] so lingering turns or gate waits
/// from a previous test can never contaminate the next test's calls or gates.
pub struct ActiveApp {
    pub state: AppState,
    pub router: Router,
    pub harness: Arc<HarnessController>,
    pub owner_backend: Arc<InMemoryOwnerBackend>,
    pub worker_backend: Arc<InMemoryWorkerBackend>,
}

impl ActiveApp {
    pub async fn shutdown(self) {
        self.harness.reset();
        self.state.comms_runtime.shutdown();
        self.state.chat_runtime.shutdown();
        self.state.hosts.shutdown_all().await;
        self.state.providers.shutdown_all().await;
    }
}

/// Running handle to the three loopback E2E listeners with bounded graceful shutdown.
pub struct E2eServerHandle {
    pub readiness: E2eReadinessInfo,
    shutdown_tx: watch::Sender<bool>,
    active: Arc<RwLock<ActiveApp>>,
    app_task: Option<tokio::task::JoinHandle<()>>,
    idp_task: Option<tokio::task::JoinHandle<()>>,
    control_task: Option<tokio::task::JoinHandle<()>>,
}

const GRACEFUL_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);

impl E2eServerHandle {
    pub fn readiness(&self) -> &E2eReadinessInfo {
        &self.readiness
    }

    /// Gracefully stops active runtimes, cancels gates/turns, and shuts down all three HTTP
    /// listeners within a bounded drain timeout so open SSE connections never hang shutdown.
    pub async fn shutdown(mut self) {
        let (state_to_stop, harness_to_stop) = {
            let guard = self.active.read().await;
            (guard.state.clone(), Arc::clone(&guard.harness))
        };
        harness_to_stop.reset();
        state_to_stop.comms_runtime.shutdown();
        state_to_stop.chat_runtime.shutdown();
        state_to_stop.hosts.shutdown_all().await;
        state_to_stop.providers.shutdown_all().await;

        let _ = self.shutdown_tx.send(true);

        let mut tasks = [
            self.control_task.take(),
            self.app_task.take(),
            self.idp_task.take(),
        ];
        let deadline = tokio::time::Instant::now() + GRACEFUL_DRAIN_TIMEOUT;
        for slot in &mut tasks {
            if let Some(handle) = slot.as_mut() {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() || tokio::time::timeout(remaining, handle).await.is_err() {
                    if let Some(timed_out) = slot.take() {
                        timed_out.abort();
                        let _ = timed_out.await;
                    }
                } else {
                    slot.take();
                }
            }
        }
    }
}

fn build_server_config(
    app_url: &str,
    idp_url: &str,
    cfg: &E2eServerConfig,
) -> anyhow::Result<Arc<ServerConfig>> {
    let mut env = HashMap::new();
    env.insert("OBJECT_STORE_BACKEND".into(), "memory".into());
    env.insert("DISPATCH_PUBLIC_URL".into(), app_url.to_string());
    let web_origins = if cfg.web_origin.trim().eq_ignore_ascii_case(app_url) {
        cfg.web_origin.clone()
    } else {
        format!("{},{app_url}", cfg.web_origin)
    };
    env.insert("DISPATCH_WEB_ORIGIN".into(), web_origins);
    env.insert("OIDC_ISSUER_URL".into(), idp_url.to_string());
    env.insert("OIDC_CLIENT_ID".into(), DEFAULT_OIDC_CLIENT_ID.to_string());
    let redirect_uri = cfg
        .oidc_redirect_uri
        .clone()
        .unwrap_or_else(|| format!("{app_url}/api/v1/auth/callback"));
    env.insert("OIDC_REDIRECT_URI".into(), redirect_uri);
    env.insert(
        "OIDC_DESKTOP_REDIRECT_URI".into(),
        "dispatch://auth/callback".into(),
    );
    env.insert("OIDC_ALLOWED_SUBJECT".into(), cfg.allowed_subject.clone());

    let server_config =
        ServerConfig::from_map(&env).context("failed to construct e2e ServerConfig")?;
    Ok(Arc::new(server_config))
}

async fn build_active_app(
    server_config: Arc<ServerConfig>,
    sessions: Arc<InMemorySessionStore>,
) -> anyhow::Result<ActiveApp> {
    let harness = Arc::new(HarnessController::new());
    let owner_backend = Arc::new(InMemoryOwnerBackend::new());
    let worker_backend = Arc::new(InMemoryWorkerBackend::new());
    seed_baseline_workspace(&owner_backend, &worker_backend).await?;

    let auth = AuthService::new(
        Arc::clone(&server_config),
        sessions,
        Arc::new(InMemoryWorkerTokenStore::new()),
        AuthPolicy::default(),
        system_clock(),
    );

    let mut registry = HarnessProviderRegistry::new();
    for kind in [
        RuntimeKind::Codex,
        RuntimeKind::Antigravity,
        RuntimeKind::CursorCloud,
    ] {
        let provider: Arc<dyn HarnessProvider> =
            Arc::new(ScriptedHarnessProvider::new(kind, Arc::clone(&harness)));
        registry.register(provider);
    }

    let providers = ProviderSetupService::in_memory_default();
    let hosts = providers.build_host_service();

    let state = AppState::with_auth(server_config, auth)
        .with_owner_backend(Arc::clone(&owner_backend) as _)
        .with_worker_backend(Arc::clone(&worker_backend) as _)
        .with_provider_setup_service(providers)
        .with_host_service(hosts)
        .with_chat_provider_registry(registry);

    let router = build_router(state.clone()).context("failed to build dispatch-server router")?;
    Ok(ActiveApp {
        state,
        router,
        harness,
        owner_backend,
        worker_backend,
    })
}

/// Starts the full loopback E2E stack (OIDC IdP + Dispatch app server + private control plane).
pub async fn start_e2e_server(cfg: E2eServerConfig) -> anyhow::Result<E2eServerHandle> {
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    // 1. Bind app listener first so we know `app_url` before constructing ServerConfig.
    let app_listener = TcpListener::bind(("127.0.0.1", cfg.app_port))
        .await
        .with_context(|| format!("failed to bind 127.0.0.1:{}", cfg.app_port))?;
    let app_addr = app_listener.local_addr()?;
    let app_url = format!("http://{app_addr}");

    // 2. Start real loopback OIDC IdP on ephemeral port.
    let (idp, idp_task) = LoopbackOidcIdp::start(
        DEFAULT_OIDC_CLIENT_ID,
        cfg.allowed_subject.clone(),
        shutdown_rx.clone(),
    )
    .await?;
    let idp_url = idp.issuer().to_string();

    // 3. Build initial seeded AppState + Router backed by its own isolated scripted harness.
    let server_config = build_server_config(&app_url, &idp_url, &cfg)?;
    let shared_sessions = Arc::new(RwLock::new(Arc::new(InMemorySessionStore::new())));
    let initial_sessions = Arc::clone(&*shared_sessions.read().await);
    let initial_app = build_active_app(Arc::clone(&server_config), initial_sessions).await?;
    let active = Arc::new(RwLock::new(initial_app));

    // 4. Serve Dispatch HTTP router through a hot-swappable proxy so `/__e2e/reset` swaps
    //    the entire backend/runtime/harness atomically without any production backdoors.
    let active_for_proxy = Arc::clone(&active);
    let proxy_router = Router::new().fallback_service(tower::service_fn(move |req: Request| {
        let active = Arc::clone(&active_for_proxy);
        async move {
            let router = { active.read().await.router.clone() };
            let resp = match router.oneshot(req).await {
                Ok(resp) => resp,
                Err(infallible) => match infallible {},
            };
            Ok::<_, Infallible>(resp)
        }
    }));

    let mut app_shutdown = shutdown_rx.clone();
    let app_task = tokio::spawn(async move {
        let _ = axum::serve(
            app_listener,
            proxy_router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .with_graceful_shutdown(async move {
            while !*app_shutdown.borrow() {
                if app_shutdown.changed().await.is_err() {
                    break;
                }
            }
        })
        .await;
    });

    // 5. Start private control plane on its own ephemeral listener.
    let rebuild_config = Arc::clone(&server_config);
    let rebuild_sessions = Arc::clone(&shared_sessions);
    let rebuild_app = Arc::new(move |clear_sessions: bool| {
        let server_config = Arc::clone(&rebuild_config);
        let sessions_lock = Arc::clone(&rebuild_sessions);
        Box::pin(async move {
            let sessions = if clear_sessions {
                let fresh_sessions = Arc::new(InMemorySessionStore::new());
                *sessions_lock.write().await = Arc::clone(&fresh_sessions);
                fresh_sessions
            } else {
                Arc::clone(&*sessions_lock.read().await)
            };
            build_active_app(server_config, sessions).await
        })
            as std::pin::Pin<
                Box<dyn std::future::Future<Output = anyhow::Result<ActiveApp>> + Send>,
            >
    });

    let control_state = Arc::new(ControlState {
        active: Arc::clone(&active),
        rebuild_app,
        idp,
        default_subject: cfg.allowed_subject,
        next_question_seq: AtomicU64::new(1),
    });
    let (control_url, control_task) = start_control_plane(control_state, shutdown_rx).await?;

    Ok(E2eServerHandle {
        readiness: E2eReadinessInfo {
            app_url,
            idp_url,
            control_url,
        },
        shutdown_tx,
        active,
        app_task: Some(app_task),
        idp_task: Some(idp_task),
        control_task: Some(control_task),
    })
}
