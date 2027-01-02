//! Dispatch Axum HTTP server, OpenAPI specification, PostgreSQL/SQLx persistence layer,
//! and integration endpoints.

pub mod auth;
pub mod db;
pub mod github_poller;
pub mod hosts;
pub mod linear_identities;
pub mod linear_subscriptions;
pub mod linear_sync;
pub mod openapi;
pub mod owner;
pub mod runtime;
pub mod storage;
pub mod worker;
pub mod writing;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use axum::extract::State;
use axum::http::{HeaderName, HeaderValue, Method, Request, header};
use axum::routing::{delete, get, patch, post, put};
use axum::{Json, Router};
use dispatch_core::config::canonicalize_strict_origin;
use dispatch_core::{
    ConfigError, ExecutionGuardrails, ObjectStoreBackend, ProjectGuardrails, RuntimeKind,
    ServerConfig, TicketStage,
};
use serde::Serialize;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tower_http::cors::{AllowOrigin, CorsLayer};
use tower_http::trace::TraceLayer;
use utoipa::ToSchema;

use crate::auth::{AuthPolicy, AuthService, CSRF_HEADER_NAME, CookieSecurityPolicy, system_clock};
use crate::db::{PostgresSessionStore, PostgresWorkerTokenStore, Repositories};
use crate::hosts::HostService;
use crate::owner::{
    ChatRuntimeEngine, ChatWorktreeManager, CommsRuntimeEngine, InMemoryOwnerBackend, OwnerBackend,
    OwnerService, PostgresOwnerBackend, ProviderSetupService, WorkspaceAiHarness,
    WorkspaceAiService,
};
use crate::runtime::{
    HarnessProvider, HarnessProviderRegistry, ManagedCodexTransport, ProviderAuthManager,
};
use crate::storage::{ArtifactStore, Redactor};
use crate::worker::{InMemoryWorkerBackend, PostgresWorkerBackend, WorkerBackend, WorkerService};
use crate::writing::{AcpWritingHarness, WritingPipeline, WritingPipelineConfig};

#[derive(Clone)]
pub struct AppState {
    pub config: Arc<ServerConfig>,
    pub auth: AuthService,
    pub db: Option<Repositories>,
    pub worker: WorkerService,
    pub owner: OwnerService,
    pub writing_pipeline: Option<Arc<WritingPipeline>>,
    pub ai_chat: WorkspaceAiService,
    pub chat_runtime: ChatRuntimeEngine,
    pub comms_runtime: CommsRuntimeEngine,
    pub providers: ProviderSetupService,
    pub hosts: HostService,
    shutdown_tx: watch::Sender<bool>,
}

/// Builds an optional shared [`WritingPipeline`] from environment key/value pairs using fail-open
/// initialization whenever `DISPATCH_WRITING_ENABLED` is enabled.
///
/// Returns `None` when the writing pipeline is not enabled in the environment so default local
/// deployments and tests incur zero overhead.
pub fn init_writing_pipeline_from_map(
    env: &HashMap<String, String>,
) -> Option<Arc<WritingPipeline>> {
    match WritingPipelineConfig::from_map(env) {
        Ok(cfg) if cfg.enabled => {
            let harness = Arc::new(AcpWritingHarness::new(cfg.acp.clone()));
            Some(Arc::new(WritingPipeline::from_config_fail_open(
                cfg, harness,
            )))
        }
        Ok(_) => None,
        Err(err) => {
            let enabled_requested = env
                .get("DISPATCH_WRITING_ENABLED")
                .map(|raw| {
                    matches!(
                        raw.trim().to_ascii_lowercase().as_str(),
                        "true" | "1" | "yes" | "on"
                    )
                })
                .unwrap_or(false);
            let raw_err = err.to_string();
            let redaction = Redactor::new().redact_str(&raw_err);
            let sanitized_err = redaction
                .redacted_str()
                .map(str::to_string)
                .unwrap_or_else(|_| "[redaction unavailable]".to_string());
            tracing::warn!(
                error = %sanitized_err,
                enabled_requested,
                "failed to load DISPATCH_WRITING_* configuration"
            );
            if enabled_requested {
                let mut fallback_cfg = WritingPipelineConfig::default();
                if let Some(raw_tag) = env.get("DISPATCH_WRITING_FALLBACK_TAG") {
                    fallback_cfg.fallback_tag = raw_tag.clone();
                }
                fallback_cfg.fallback_tag = fallback_cfg.sanitized_fallback_tag();
                Some(Arc::new(WritingPipeline::from_init_error(
                    fallback_cfg,
                    sanitized_err,
                )))
            } else {
                None
            }
        }
    }
}

fn init_writing_pipeline_from_env() -> Option<Arc<WritingPipeline>> {
    let env: HashMap<String, String> = std::env::vars().collect();
    init_writing_pipeline_from_map(&env)
}

fn init_artifact_store(config: &ServerConfig) -> Option<Arc<ArtifactStore>> {
    match ArtifactStore::from_config(&config.object_store) {
        Ok(store) => Some(Arc::new(store)),
        Err(err) => {
            tracing::warn!(
                error = %err,
                backend = ?config.object_store.backend,
                "failed to initialize artifact store; worker artifact uploads will return 503"
            );
            None
        }
    }
}

fn collect_ai_extra_secrets(config: &ServerConfig) -> Vec<String> {
    let mut secrets = Vec::new();
    if let Some(ref db_url) = config.database_url {
        secrets.push(db_url.clone());
    }
    if let Some(ref access_key_id) = config.object_store.access_key_id {
        secrets.push(access_key_id.clone());
    }
    if let Some(ref secret_access_key) = config.object_store.secret_access_key {
        secrets.push(secret_access_key.clone());
    }
    secrets
}

impl AppState {
    fn begin_shutdown(&self) {
        self.shutdown_tx.send_replace(true);
        // Losing a host completes its running RPCs and wakes the queues. Stop workers
        // claiming their successors before those RPCs fail.
        self.comms_runtime.shutdown();
        self.chat_runtime.shutdown();
        self.hosts.registry().disconnect_all();
    }

    /// Stop new work on signal and allow existing HTTP requests and upgraded sockets to drain.
    pub async fn serve_with_shutdown(
        self,
        listener: TcpListener,
        signal: impl Future<Output = ()>,
    ) -> anyhow::Result<()> {
        // Axum spawns a task per connection. Dropping the serve future alone would let a
        // stalled body resume its handler after we tear down the services it depends on.
        let cancel_http = watch::Sender::new(false);
        let cancel = cancel_http.clone();
        let stopping = self.shutdown_tx.clone();
        let router = build_router(self.clone())
            .context("failed to initialize Dispatch HTTP router")?
            .layer(axum::middleware::from_fn(
                move |request: axum::extract::Request, next: axum::middleware::Next| {
                    let mut cancelled = cancel.subscribe();
                    let reject = *stopping.borrow();
                    async move {
                        use axum::response::IntoResponse;
                        let unavailable = http::StatusCode::SERVICE_UNAVAILABLE;
                        if reject {
                            return unavailable.into_response();
                        }
                        tokio::select! {
                            biased;
                            _ = cancelled.wait_for(|stop| *stop) => unavailable.into_response(),
                            response = next.run(request) => response,
                        }
                    }
                },
            ));
        let mut shutdown = self.shutdown_tx.subscribe();
        let server = axum::serve(
            listener,
            router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .with_graceful_shutdown(async move {
            let _ = shutdown.wait_for(|stop| *stop).await;
        })
        .into_future();
        let result = self.drain_server(server, signal, cancel_http).await;
        self.hosts.shutdown_all().await;
        self.providers.shutdown_all().await;
        // Let workers finish any claim/requeue transaction before the runtime drops.
        if tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(
                self.chat_runtime.drain_claims(),
                self.comms_runtime.drain_claims()
            );
        })
        .await
        .is_err()
        {
            tracing::warn!("timed out draining chat and comms claims");
        }
        result.context("dispatch-server terminated with error")
    }

    async fn drain_server(
        &self,
        server: impl Future<Output = std::io::Result<()>>,
        signal: impl Future<Output = ()>,
        cancel_http: watch::Sender<bool>,
    ) -> std::io::Result<()> {
        tokio::pin!(server);
        let result = tokio::select! {
            result = &mut server => {
                self.begin_shutdown();
                result
            },
            () = signal => {
                self.begin_shutdown();
                let drain = async {
                    server.await?;
                    // Axum detaches WebSocket upgrades. Their receivers stay alive until
                    // the close frames have been sent, even after HTTP has drained.
                    self.shutdown_tx.closed().await;
                    Ok(())
                };
                match tokio::time::timeout(Duration::from_secs(5), drain).await {
                    Ok(result) => result,
                    Err(_) => {
                        tracing::warn!("server drain deadline exceeded, cancelling HTTP handlers");
                        Ok(())
                    }
                }
            }
        };
        // Even an early serve error can leave handlers and upgraded sockets alive.
        // Give both groups a shared cancellation deadline before service teardown.
        cancel_http.send_replace(true);
        let _ = tokio::time::timeout(Duration::from_secs(1), async {
            tokio::join!(self.shutdown_tx.closed(), cancel_http.closed());
        })
        .await;
        result
    }

    fn spawn_sse(&self, producer: impl Future<Output = ()> + Send + 'static) {
        let mut shutdown = self.shutdown_tx.subscribe();
        tokio::spawn(async move {
            // Cancel the whole producer, including backlog queries and blocked channel sends.
            tokio::select! {
                biased;
                _ = shutdown.wait_for(|stop| *stop) => {}
                () = producer => {}
            }
        });
    }

    pub fn new(config: ServerConfig) -> Self {
        let config = Arc::new(config);
        let auth = AuthService::in_memory(Arc::clone(&config));
        let artifacts = init_artifact_store(&config);
        let writing_pipeline = init_writing_pipeline_from_env();
        let mut worker = WorkerService::new(Arc::new(InMemoryWorkerBackend::new()), artifacts);
        if let Some(ref pipeline) = writing_pipeline {
            worker = worker.with_writing_pipeline(Arc::clone(pipeline));
        }
        let owner = OwnerService::new(Arc::new(InMemoryOwnerBackend::new()), Arc::clone(&config));
        let ai_chat =
            WorkspaceAiService::from_env().with_extra_secrets(collect_ai_extra_secrets(&config));
        let providers = ProviderSetupService::in_memory_default();
        let hosts = providers.build_host_service();
        let chat_runtime = ChatRuntimeEngine::from_env().with_host_service(hosts.clone());
        let comms_runtime = CommsRuntimeEngine::new();
        Self {
            shutdown_tx: watch::Sender::new(false),
            config,
            auth,
            db: None,
            worker,
            owner,
            writing_pipeline,
            ai_chat,
            chat_runtime,
            comms_runtime,
            providers,
            hosts,
        }
    }

    pub fn with_auth(config: Arc<ServerConfig>, auth: AuthService) -> Self {
        let artifacts = init_artifact_store(&config);
        let writing_pipeline = init_writing_pipeline_from_env();
        let mut worker = WorkerService::new(Arc::new(InMemoryWorkerBackend::new()), artifacts);
        if let Some(ref pipeline) = writing_pipeline {
            worker = worker.with_writing_pipeline(Arc::clone(pipeline));
        }
        let owner = OwnerService::new(Arc::new(InMemoryOwnerBackend::new()), Arc::clone(&config));
        let ai_chat =
            WorkspaceAiService::from_env().with_extra_secrets(collect_ai_extra_secrets(&config));
        let providers = ProviderSetupService::in_memory_default();
        let hosts = providers.build_host_service();
        let chat_runtime = ChatRuntimeEngine::from_env().with_host_service(hosts.clone());
        let comms_runtime = CommsRuntimeEngine::new();
        Self {
            shutdown_tx: watch::Sender::new(false),
            config,
            auth,
            db: None,
            worker,
            owner,
            writing_pipeline,
            ai_chat,
            chat_runtime,
            comms_runtime,
            providers,
            hosts,
        }
    }

    /// Constructs [`AppState`] backed by a PostgreSQL [`sqlx::PgPool`], wiring
    /// [`PostgresSessionStore`], [`PostgresWorkerTokenStore`], [`PostgresWorkerBackend`],
    /// [`PostgresOwnerBackend`], and any environment-configured [`WritingPipeline`].
    pub fn with_postgres(config: Arc<ServerConfig>, pool: sqlx::PgPool) -> Self {
        let repos = Repositories::new(pool.clone());
        let auth = AuthService::new(
            Arc::clone(&config),
            Arc::new(PostgresSessionStore::new(pool.clone())),
            Arc::new(PostgresWorkerTokenStore::new(pool)),
            AuthPolicy::default(),
            system_clock(),
        );
        let artifacts = init_artifact_store(&config);
        let writing_pipeline = init_writing_pipeline_from_env();
        let mut worker = WorkerService::new(
            Arc::new(PostgresWorkerBackend::new(repos.clone())),
            artifacts,
        );
        if let Some(ref pipeline) = writing_pipeline {
            worker = worker.with_writing_pipeline(Arc::clone(pipeline));
        }
        let owner = OwnerService::new(
            Arc::new(PostgresOwnerBackend::new(repos.clone())),
            Arc::clone(&config),
        );
        let ai_chat =
            WorkspaceAiService::from_env().with_extra_secrets(collect_ai_extra_secrets(&config));
        let providers = ProviderSetupService::in_memory_default();
        let hosts = providers.build_host_service();
        let chat_runtime = ChatRuntimeEngine::from_env().with_host_service(hosts.clone());
        let comms_runtime = CommsRuntimeEngine::new();
        Self {
            shutdown_tx: watch::Sender::new(false),
            config,
            auth,
            db: Some(repos),
            worker,
            owner,
            writing_pipeline,
            ai_chat,
            chat_runtime,
            comms_runtime,
            providers,
            hosts,
        }
    }

    /// Replaces the worker persistence backend while keeping the configured artifact store and
    /// writing pipeline.
    pub fn with_worker_backend(mut self, backend: Arc<dyn WorkerBackend>) -> Self {
        let artifacts = self.worker.artifacts().cloned();
        let writing = self.writing_pipeline.clone();
        let mut worker = WorkerService::new(backend, artifacts);
        if let Some(pipeline) = writing {
            worker = worker.with_writing_pipeline(pipeline);
        }
        self.worker = worker;
        self
    }

    /// Replaces the owner workspace persistence backend while preserving any attached
    /// [`crate::runtime::ExecutionSupervisor`].
    pub fn with_owner_backend(mut self, backend: Arc<dyn OwnerBackend>) -> Self {
        self.owner = self.owner.with_backend(backend);
        self
    }

    /// Attaches an [`crate::runtime::ExecutionSupervisor`] to the owner workspace service so
    /// unknown-outcome hold reconciliations also release live in-memory supervisor locks and
    /// adapter slots.
    pub fn with_execution_supervisor(
        mut self,
        supervisor: Arc<crate::runtime::ExecutionSupervisor>,
    ) -> Self {
        self.owner = self.owner.with_execution_supervisor(supervisor);
        self
    }

    /// Replaces the artifact store used by worker artifact uploads while keeping any configured
    /// writing pipeline.
    pub fn with_artifact_store(mut self, artifacts: Arc<ArtifactStore>) -> Self {
        let backend = Arc::clone(self.worker.backend());
        let writing = self.writing_pipeline.clone();
        let mut worker = WorkerService::new(backend, Some(artifacts));
        if let Some(pipeline) = writing {
            worker = worker.with_writing_pipeline(pipeline);
        }
        self.worker = worker;
        self
    }

    /// Attaches an optional central human-facing [`WritingPipeline`] for Decision Inbox cards
    /// created by worker question escalations and shared server services.
    pub fn with_writing_pipeline(mut self, pipeline: Arc<WritingPipeline>) -> Self {
        self.worker = self.worker.with_writing_pipeline(Arc::clone(&pipeline));
        self.writing_pipeline = Some(pipeline);
        self
    }

    /// Replaces the workspace AI chat harness backing `POST /api/v1/ai/chat`.
    pub fn with_ai_harness(mut self, harness: Arc<dyn WorkspaceAiHarness>) -> Self {
        self.ai_chat = WorkspaceAiService::new(
            harness,
            crate::owner::ai::DEFAULT_AI_CHAT_MAX_CONCURRENT,
            crate::owner::ai::DEFAULT_AI_CHAT_TIMEOUT,
        )
        .with_extra_secrets(collect_ai_extra_secrets(&self.config));
        self
    }

    /// Replaces the full [`WorkspaceAiService`] backing `POST /api/v1/ai/chat`.
    pub fn with_ai_service(mut self, service: WorkspaceAiService) -> Self {
        self.ai_chat = service.with_extra_secrets(collect_ai_extra_secrets(&self.config));
        self
    }

    /// Registers or replaces a single [`HarnessProvider`] in the live chat runtime engine.
    pub fn with_chat_provider(mut self, provider: Arc<dyn HarnessProvider>) -> Self {
        self.chat_runtime = self.chat_runtime.with_provider(provider);
        self
    }

    /// Replaces the full [`HarnessProviderRegistry`] in the live chat runtime engine.
    pub fn with_chat_provider_registry(mut self, registry: HarnessProviderRegistry) -> Self {
        self.chat_runtime = self.chat_runtime.with_provider_registry(registry);
        self
    }

    /// Replaces the [`ChatWorktreeManager`] backing opt-in repo-bound chat checkpoints.
    pub fn with_chat_worktree_manager(mut self, worktrees: Arc<dyn ChatWorktreeManager>) -> Self {
        self.chat_runtime = self.chat_runtime.with_worktree_manager(worktrees);
        self
    }

    /// Overrides the per-approval wait timeout for live mid-turn chat approvals.
    pub fn with_chat_approval_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.chat_runtime = self.chat_runtime.with_approval_timeout(timeout);
        self
    }

    /// Replaces the [`ProviderSetupService`] backing `/api/v1/providers*` and rebuilds the
    /// paired [`HostService`] sharing its cipher, transports, and data directory.
    pub fn with_provider_setup_service(mut self, providers: ProviderSetupService) -> Self {
        let hosts = providers.build_host_service();
        self.providers = providers;
        self.hosts = hosts.clone();
        self.chat_runtime = self.chat_runtime.with_host_service(hosts);
        self
    }

    /// Replaces the [`HostService`] backing `/api/v1/hosts*` and `/api/v1/agents/{agent_id}/auth*`.
    pub fn with_host_service(mut self, hosts: HostService) -> Self {
        self.hosts = hosts.clone();
        self.chat_runtime = self.chat_runtime.with_host_service(hosts);
        self
    }

    /// Replaces the [`ProviderAuthManager`] used for official CLI login/probe/logout flows.
    pub fn with_provider_auth_manager(mut self, auth_manager: Arc<ProviderAuthManager>) -> Self {
        self.providers = self.providers.with_auth_manager(Arc::clone(&auth_manager));
        self.hosts = self.hosts.with_auth_manager(auth_manager);
        self.chat_runtime = self.chat_runtime.with_host_service(self.hosts.clone());
        self
    }

    /// Replaces the [`ManagedCodexTransport`] used when Codex runs in `managed_local` mode.
    pub fn with_managed_codex_transport(
        mut self,
        transport: Arc<dyn ManagedCodexTransport>,
    ) -> Self {
        self.providers = self.providers.with_codex_transport(Arc::clone(&transport));
        self.hosts = self.hosts.with_codex_transport(transport);
        self.chat_runtime = self.chat_runtime.with_host_service(self.hosts.clone());
        self
    }
}

/// Liveness health check response payload.
#[derive(Debug, Serialize, ToSchema)]
pub struct HealthResponse {
    pub status: &'static str,
    pub service: &'static str,
    pub version: &'static str,
}

/// Public server architecture capabilities, defaults, and guardrails metadata.
#[derive(Debug, Serialize, ToSchema)]
pub struct MetaResponse {
    pub service: &'static str,
    pub version: &'static str,
    pub stages: Vec<TicketStage>,
    pub runtimes: Vec<RuntimeKind>,
    pub oidc_configured: bool,
    pub object_store_backend: ObjectStoreBackend,
    pub log_retention_days: u32,
    pub execution_guardrails: ExecutionGuardrails,
    pub project_guardrails: ProjectGuardrails,
}

macro_rules! define_api_routes {
    (
        $( ($method:ident, $path:literal, $handler:path) ),+ $(,)?
    ) => {
        #[cfg(test)]
        pub(crate) const REGISTERED_API_OPERATIONS: &[(&str, &str)] = &[
            $( ($path, stringify!($method)) ),+
        ];

        fn mount_api_routes(router: Router<AppState>) -> Router<AppState> {
            router
                $( .route($path, $method($handler)) )+
        }
    };
}

define_api_routes!(
    (get, "/healthz", healthz),
    (get, "/api/v1/meta", meta),
    (get, "/api/v1/auth/login", auth::handlers::web_login),
    (get, "/api/v1/auth/callback", auth::handlers::web_callback),
    (
        post,
        "/api/v1/auth/desktop/start",
        auth::handlers::desktop_start
    ),
    (
        post,
        "/api/v1/auth/desktop/exchange",
        auth::handlers::desktop_exchange
    ),
    (get, "/api/v1/auth/me", auth::handlers::auth_me),
    (get, "/api/v1/auth/csrf", auth::handlers::auth_csrf),
    (post, "/api/v1/auth/logout", auth::handlers::auth_logout),
    (
        post,
        "/api/v1/auth/worker-tokens",
        auth::handlers::issue_worker_token
    ),
    (
        post,
        "/api/v1/auth/worker-tokens/{token_id}/revoke",
        auth::handlers::revoke_worker_token
    ),
    (get, "/api/v1/dashboard", owner::handlers::get_dashboard),
    (get, "/api/v1/tickets", owner::handlers::list_tickets),
    (post, "/api/v1/tickets", owner::handlers::create_ticket),
    (
        get,
        "/api/v1/tickets/{ticket_id}",
        owner::handlers::get_ticket_detail
    ),
    (
        patch,
        "/api/v1/tickets/{ticket_id}",
        owner::handlers::update_ticket
    ),
    (
        post,
        "/api/v1/tickets/{ticket_id}/stage",
        owner::handlers::transition_ticket_stage
    ),
    (
        post,
        "/api/v1/tickets/{ticket_id}/stop",
        owner::handlers::stop_ticket
    ),
    (
        delete,
        "/api/v1/tickets/{ticket_id}/stop",
        owner::handlers::resume_ticket
    ),
    (get, "/api/v1/search", owner::handlers::search_workspace),
    (
        get,
        "/api/v1/saved-views",
        owner::handlers::list_saved_views
    ),
    (
        post,
        "/api/v1/saved-views",
        owner::handlers::create_saved_view
    ),
    (
        delete,
        "/api/v1/saved-views/{view_id}",
        owner::handlers::delete_saved_view
    ),
    (get, "/api/v1/inbox", owner::handlers::list_inbox),
    (
        post,
        "/api/v1/inbox/{card_id}/resolve",
        owner::handlers::resolve_inbox_card
    ),
    (
        post,
        "/api/v1/questions/{question_id}/answer",
        owner::questions::answer_agent_question
    ),
    (
        post,
        "/api/v1/questions/{question_id}/dismiss",
        owner::questions::dismiss_agent_question
    ),
    (
        get,
        "/api/v1/agents",
        owner::handlers::list_agents_and_teams
    ),
    (post, "/api/v1/agents", owner::handlers::create_agent),
    (
        patch,
        "/api/v1/agents/{agent_id}",
        owner::handlers::update_agent_config
    ),
    (
        post,
        "/api/v1/agents/{agent_id}/tokens/rotate",
        owner::handlers::rotate_agent_token
    ),
    (
        post,
        "/api/v1/agents/roster-requests",
        owner::handlers::create_roster_request
    ),
    (
        patch,
        "/api/v1/teams/{team_id}",
        owner::comms_handlers::update_team
    ),
    (
        get,
        "/api/v1/comms/rooms",
        owner::comms_handlers::list_comms_rooms
    ),
    (
        post,
        "/api/v1/comms/rooms",
        owner::comms_handlers::create_comms_room
    ),
    (
        get,
        "/api/v1/comms/rooms/{room_id}",
        owner::comms_handlers::get_comms_room
    ),
    (
        get,
        "/api/v1/comms/events/stream",
        owner::comms_handlers::stream_comms_events
    ),
    (
        post,
        "/api/v1/comms/rooms/{room_id}/messages",
        owner::comms_handlers::post_owner_comms_message
    ),
    (
        post,
        "/api/v1/comms/rooms/{room_id}/pause",
        owner::comms_handlers::pause_comms_room
    ),
    (
        post,
        "/api/v1/comms/rooms/{room_id}/continue",
        owner::comms_handlers::continue_comms_room
    ),
    (
        post,
        "/api/v1/comms/rooms/{room_id}/close",
        owner::comms_handlers::close_comms_room
    ),
    (
        post,
        "/api/v1/comms/rooms/{room_id}/participants",
        owner::comms_handlers::invite_owner_comms_participant
    ),
    (
        post,
        "/api/v1/comms/rooms/{room_id}/approvals/{card_id}/resolve",
        owner::comms_handlers::resolve_comms_approval
    ),
    (get, "/api/v1/projects", owner::handlers::list_projects),
    (post, "/api/v1/projects", owner::handlers::create_project),
    (
        post,
        "/api/v1/projects/{project_id}/stop",
        owner::handlers::stop_project
    ),
    (
        delete,
        "/api/v1/projects/{project_id}/stop",
        owner::handlers::resume_project
    ),
    (get, "/api/v1/routines", owner::handlers::list_routines),
    (post, "/api/v1/routines", owner::handlers::create_routine),
    (
        patch,
        "/api/v1/routines/{routine_id}",
        owner::handlers::update_routine
    ),
    (get, "/api/v1/products", owner::handlers::list_products),
    (post, "/api/v1/products", owner::handlers::create_product),
    (
        patch,
        "/api/v1/products/{product_id}",
        owner::handlers::update_product
    ),
    (
        patch,
        "/api/v1/products/{product_id}/policy",
        owner::handlers::update_product_policy
    ),
    (get, "/api/v1/settings", owner::handlers::get_settings),
    (
        patch,
        "/api/v1/settings/linear-mappings/{team_id}",
        owner::handlers::update_linear_mappings
    ),
    (
        get,
        "/api/v1/settings/model-policy",
        hosts::get_model_policy
    ),
    (
        put,
        "/api/v1/settings/model-policy",
        hosts::update_model_policy
    ),
    (get, "/api/v1/providers", owner::handlers::list_providers),
    (
        put,
        "/api/v1/providers/{runtime_kind}",
        owner::handlers::update_provider
    ),
    (
        post,
        "/api/v1/providers/{runtime_kind}/auth/start",
        owner::handlers::start_provider_auth
    ),
    (
        get,
        "/api/v1/providers/{runtime_kind}/auth/status",
        owner::handlers::get_provider_auth_status
    ),
    (
        post,
        "/api/v1/providers/{runtime_kind}/auth/submit-code",
        owner::handlers::submit_provider_auth_code
    ),
    (
        post,
        "/api/v1/providers/{runtime_kind}/auth/cancel",
        owner::handlers::cancel_provider_auth
    ),
    (
        post,
        "/api/v1/providers/{runtime_kind}/test",
        owner::handlers::test_provider
    ),
    (
        delete,
        "/api/v1/providers/{runtime_kind}/credentials",
        owner::handlers::delete_provider_credentials
    ),
    (get, "/api/v1/hosts", hosts::list_hosts),
    (
        post,
        "/api/v1/hosts/pairing-tokens",
        hosts::create_host_pairing_token
    ),
    (post, "/api/v1/hosts/link", hosts::link_host),
    (get, "/api/v1/hosts/ws", hosts::ws_host_tunnel),
    (patch, "/api/v1/hosts/{host_id}", hosts::rename_host),
    (delete, "/api/v1/hosts/{host_id}", hosts::unlink_host),
    (get, "/api/v1/agents/{agent_id}/auth", hosts::get_agent_auth),
    (
        put,
        "/api/v1/agents/{agent_id}/auth",
        hosts::update_agent_auth
    ),
    (
        post,
        "/api/v1/agents/{agent_id}/auth/start",
        hosts::start_agent_auth
    ),
    (
        get,
        "/api/v1/agents/{agent_id}/auth/status",
        hosts::get_agent_auth_status
    ),
    (
        post,
        "/api/v1/agents/{agent_id}/auth/submit-code",
        hosts::submit_agent_auth_code
    ),
    (
        post,
        "/api/v1/agents/{agent_id}/auth/cancel",
        hosts::cancel_agent_auth
    ),
    (
        post,
        "/api/v1/agents/{agent_id}/auth/test",
        hosts::test_agent_auth
    ),
    (
        delete,
        "/api/v1/agents/{agent_id}/auth",
        hosts::sign_out_agent_auth
    ),
    (
        get,
        "/api/v1/agents/{agent_id}/models",
        hosts::list_agent_models
    ),
    (post, "/api/v1/ai/chat", owner::handlers::workspace_ai_chat),
    (
        get,
        "/api/v1/chat/sessions",
        owner::handlers::list_chat_sessions
    ),
    (
        post,
        "/api/v1/chat/sessions",
        owner::handlers::create_chat_session
    ),
    (
        get,
        "/api/v1/chat/sessions/{session_id}",
        owner::handlers::get_chat_session
    ),
    (
        patch,
        "/api/v1/chat/sessions/{session_id}",
        owner::handlers::update_chat_session
    ),
    (
        post,
        "/api/v1/chat/sessions/{session_id}/messages",
        owner::handlers::post_chat_message
    ),
    (
        get,
        "/api/v1/chat/providers",
        owner::handlers::list_chat_providers
    ),
    (
        get,
        "/api/v1/chat/skills",
        owner::handlers::list_chat_skills
    ),
    (
        get,
        "/api/v1/chat/stream",
        owner::handlers::stream_org_chat_events
    ),
    (
        post,
        "/api/v1/chat/sessions/{session_id}/compact",
        owner::handlers::compact_chat_session
    ),
    (
        post,
        "/api/v1/chat/sessions/{session_id}/turns",
        owner::handlers::create_chat_turn
    ),
    (
        get,
        "/api/v1/chat/sessions/{session_id}/turns",
        owner::handlers::list_chat_turns
    ),
    (
        post,
        "/api/v1/chat/sessions/{session_id}/turns/{turn_id}/interrupt",
        owner::handlers::interrupt_chat_turn
    ),
    (
        post,
        "/api/v1/chat/sessions/{session_id}/turns/{turn_id}/steer",
        owner::handlers::steer_chat_turn
    ),
    (
        post,
        "/api/v1/chat/sessions/{session_id}/approvals/{decision_card_id}/resolve",
        owner::handlers::resolve_chat_approval
    ),
    (
        get,
        "/api/v1/chat/sessions/{session_id}/turns/{turn_id}/diff",
        owner::handlers::get_chat_turn_diff
    ),
    (
        post,
        "/api/v1/chat/sessions/{session_id}/checkpoints/{turn_id}/rollback",
        owner::handlers::rollback_chat_checkpoint
    ),
    (
        get,
        "/api/v1/chat/sessions/{session_id}/events",
        owner::handlers::list_chat_events
    ),
    (
        get,
        "/api/v1/chat/sessions/{session_id}/stream",
        owner::handlers::stream_chat_session_events
    ),
    (
        get,
        "/api/v1/chat/sessions/{session_id}/ws",
        owner::handlers::ws_chat_session_events
    ),
    (
        post,
        "/api/v1/chat/sessions/{session_id}/read",
        owner::handlers::mark_chat_session_read
    ),
    (get, "/api/v1/worker/me", auth::handlers::worker_me),
    (
        get,
        "/api/v1/worker/tasks/{ticket_id}/context",
        worker::handlers::get_task_context
    ),
    (
        post,
        "/api/v1/worker/tasks/{ticket_id}/progress",
        worker::handlers::report_progress
    ),
    (
        post,
        "/api/v1/worker/tasks/{ticket_id}/questions",
        worker::handlers::ask_question
    ),
    (
        post,
        "/api/v1/worker/tasks/{ticket_id}/consultations",
        worker::handlers::consult_agent
    ),
    (
        post,
        "/api/v1/worker/tasks/{ticket_id}/child-tickets",
        worker::handlers::create_child_ticket
    ),
    (
        post,
        "/api/v1/worker/tasks/{ticket_id}/artifacts",
        worker::handlers::upload_artifact
    ),
    (
        post,
        "/api/v1/worker/tasks/{ticket_id}/pull-requests",
        worker::handlers::report_pull_request
    ),
    (
        get,
        "/api/v1/worker/comms/reachable-agents",
        owner::comms_handlers::worker_list_reachable_agents
    ),
    (
        post,
        "/api/v1/worker/comms/rooms",
        owner::comms_handlers::worker_open_comms_room
    ),
    (
        post,
        "/api/v1/worker/comms/rooms/{room_id}/messages",
        owner::comms_handlers::worker_post_comms_message
    ),
    (
        post,
        "/api/v1/worker/comms/rooms/{room_id}/invite",
        owner::comms_handlers::worker_invite_comms_participant
    ),
    (
        post,
        "/api/v1/worker/comms/rooms/{room_id}/escalate",
        owner::comms_handlers::worker_escalate_comms_room
    ),
    (
        post,
        "/api/v1/worker/comms/rooms/{room_id}/close",
        owner::comms_handlers::worker_close_comms_room
    ),
    (
        post,
        "/api/v1/worker/questions",
        owner::questions::worker_create_agent_question
    ),
);

/// Appends baseline defensive HTTP security headers to every API response.
async fn security_headers_middleware(
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    response
}

/// Builds the Axum router, failing closed if any configured CORS web origin is invalid.
pub fn build_router(state: AppState) -> Result<Router, ConfigError> {
    if state.config.web_origins.is_empty() {
        return Err(ConfigError::InvalidValue {
            key: "DISPATCH_WEB_ORIGIN",
            value: String::new(),
        });
    }

    let cookie_security = state.auth.cookie_security();
    let mut allowed_origins = Vec::with_capacity(state.config.web_origins.len());
    for origin in &state.config.web_origins {
        let canonical =
            canonicalize_strict_origin(origin).ok_or_else(|| ConfigError::InvalidValue {
                key: "DISPATCH_WEB_ORIGIN",
                value: origin.clone(),
            })?;
        let header = HeaderValue::from_str(&canonical).map_err(|_| ConfigError::InvalidValue {
            key: "DISPATCH_WEB_ORIGIN",
            value: origin.clone(),
        })?;
        let permitted = match cookie_security {
            // Mirror `AuthService::allowed_csrf_origins()`: fail closed to an empty CORS
            // allowlist on non-loopback plaintext HTTP deployments.
            CookieSecurityPolicy::InsecureNonLoopbackHttp => false,
            // Strip ordinary plaintext `http://` web origins under `Secure` deployments, while
            // preserving Tauri's desktop custom-protocol origin `http://tauri.localhost` (used by
            // packaged Windows/Android Tauri v2 builds with Bearer auth) alongside `https://` and
            // `tauri://` origins.
            CookieSecurityPolicy::Secure => {
                !canonical.starts_with("http://") || canonical == "http://tauri.localhost"
            }
            CookieSecurityPolicy::LocalDevHttp => true,
        };
        if permitted && !allowed_origins.contains(&header) {
            allowed_origins.push(header);
        }
    }

    let cors = CorsLayer::new()
        .allow_origin(AllowOrigin::list(allowed_origins))
        .allow_credentials(true)
        .allow_methods([
            Method::GET,
            Method::POST,
            Method::PUT,
            Method::PATCH,
            Method::DELETE,
        ])
        .allow_headers([
            header::AUTHORIZATION,
            header::CONTENT_TYPE,
            header::ACCEPT,
            HeaderName::from_static(CSRF_HEADER_NAME),
        ]);

    // Log only method and path (never query strings like OIDC `?code=&state=` or auth headers).
    let trace_layer = TraceLayer::new_for_http().make_span_with(|request: &Request<_>| {
        tracing::info_span!(
            "http_request",
            method = %request.method(),
            path = %request.uri().path(),
        )
    });

    let auth_rate_limit_state = auth::rate_limit::AuthRateLimitState {
        limiter: Arc::clone(state.auth.rate_limiter()),
        trusted_proxies: Arc::new(auth::rate_limit::TrustedProxySet::new(
            state.config.trusted_proxy_ips.iter().copied(),
        )),
    };

    Ok(mount_api_routes(Router::new())
        .layer(axum::middleware::from_fn_with_state(
            auth_rate_limit_state,
            auth::rate_limit::auth_rate_limit_middleware,
        ))
        .layer(trace_layer)
        .layer(cors)
        .layer(axum::middleware::from_fn(security_headers_middleware))
        .with_state(state))
}

/// `GET /healthz` — unauthenticated liveness check.
#[utoipa::path(
    get,
    path = "/healthz",
    tag = "system",
    responses(
        (status = 200, description = "Service is healthy", body = HealthResponse)
    )
)]
pub(crate) async fn healthz() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok",
        service: "dispatch-server",
        version: env!("CARGO_PKG_VERSION"),
    })
}

/// `GET /api/v1/meta` — returns secret-free server metadata, supported stages/runtimes, and guardrail defaults.
#[utoipa::path(
    get,
    path = "/api/v1/meta",
    tag = "system",
    responses(
        (status = 200, description = "Secret-free server capabilities and defaults", body = MetaResponse)
    )
)]
pub(crate) async fn meta(State(state): State<AppState>) -> Json<MetaResponse> {
    let cfg = &state.config;
    Json(MetaResponse {
        service: "dispatch-server",
        version: env!("CARGO_PKG_VERSION"),
        stages: TicketStage::ALL.to_vec(),
        runtimes: RuntimeKind::ALL.to_vec(),
        oidc_configured: cfg.oidc.is_configured(),
        object_store_backend: cfg.object_store.backend,
        log_retention_days: cfg.object_store.log_retention_days,
        execution_guardrails: cfg.execution_guardrails,
        project_guardrails: cfg.project_guardrails,
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use axum::body::{Body, to_bytes};
    use axum::http::{Request, StatusCode, header};
    use serde_json::Value;
    use tower::ServiceExt;

    use super::*;

    fn test_state() -> AppState {
        let mut env = HashMap::new();
        env.insert("OBJECT_STORE_BACKEND".into(), "s3".into());
        env.insert(
            "OBJECT_STORE_ENDPOINT".into(),
            "https://s3.us-west-004.backblazeb2.com".into(),
        );
        env.insert("OBJECT_STORE_REGION".into(), "us-west-004".into());
        env.insert("OBJECT_STORE_BUCKET".into(), "dispatch-test-bucket".into());
        env.insert("OBJECT_STORE_ACCESS_KEY_ID".into(), "test-key-id".into());
        env.insert(
            "OBJECT_STORE_SECRET_ACCESS_KEY".into(),
            "super-secret-key".into(),
        );
        env.insert(
            "OIDC_ISSUER_URL".into(),
            "https://id.example.internal".into(),
        );
        env.insert("OIDC_CLIENT_ID".into(), "dispatch-web".into());
        env.insert("OIDC_ALLOWED_SUBJECT".into(), "owner-sub-test".into());

        let config = ServerConfig::from_map(&env).expect("valid test config");
        AppState::new(config)
    }

    fn test_router() -> Router {
        build_router(test_state()).expect("valid router")
    }

    #[tokio::test]
    async fn early_server_exit_cancels_handlers_and_drains_both_shutdown_channels() {
        use futures_util::FutureExt;

        for handler_first in [true, false] {
            let state = test_state();
            let socket = state.shutdown_tx.subscribe();
            let (cancel_http, handler) = watch::channel(false);
            let server = std::future::ready(Err(std::io::Error::other("serve failed")));
            let mut drain =
                std::pin::pin!(state.drain_server(server, std::future::pending(), cancel_http));
            assert!(drain.as_mut().now_or_never().is_none());
            assert!(*handler.borrow());
            assert!(*socket.borrow());
            let (first, last) = if handler_first {
                (handler, socket)
            } else {
                (socket, handler)
            };
            drop(first);
            assert!(drain.as_mut().now_or_never().is_none());
            drop(last);
            assert_eq!(drain.await.unwrap_err().to_string(), "serve failed");
        }
    }

    #[tokio::test]
    async fn healthz_returns_ok() {
        let app = test_router();
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/healthz")
                    .body(Body::empty())
                    .expect("build request"),
            )
            .await
            .expect("serve request");

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body");
        let parsed: Value = serde_json::from_slice(&body).expect("parse json");
        assert_eq!(parsed["status"], "ok");
        assert_eq!(parsed["service"], "dispatch-server");
    }

    #[tokio::test]
    async fn meta_returns_architecture_defaults_without_secrets() {
        let app = test_router();
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/meta")
                    .header(header::ORIGIN, "tauri://localhost")
                    .body(Body::empty())
                    .expect("build request"),
            )
            .await
            .expect("serve request");

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .and_then(|v| v.to_str().ok()),
            Some("tauri://localhost")
        );

        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body");
        let body_str = std::str::from_utf8(&body).expect("utf-8 body");
        assert!(!body_str.contains("super-secret-key"));

        let parsed: Value = serde_json::from_str(body_str).expect("parse json");
        assert_eq!(parsed["oidc_configured"], true);
        assert_eq!(parsed["object_store_backend"], "s3");
        assert_eq!(parsed["stages"].as_array().map(Vec::len), Some(6));
        assert_eq!(
            parsed["runtimes"],
            serde_json::json!(["codex", "cursor_cloud", "antigravity"])
        );
    }

    #[tokio::test]
    async fn cors_omits_allow_origin_for_unconfigured_origin() {
        let app = test_router();
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/meta")
                    .header(header::ORIGIN, "https://untrusted.example")
                    .body(Body::empty())
                    .expect("build request"),
            )
            .await
            .expect("serve request");

        assert!(
            response
                .headers()
                .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .is_none()
        );
    }

    #[tokio::test]
    async fn cors_preflight_returns_explicit_header_allowlist() {
        let app = test_router();
        let response = app
            .oneshot(
                Request::builder()
                    .method(Method::OPTIONS)
                    .uri("/api/v1/meta")
                    .header(header::ORIGIN, "http://localhost:5173")
                    .header(header::ACCESS_CONTROL_REQUEST_METHOD, "GET")
                    .header(
                        header::ACCESS_CONTROL_REQUEST_HEADERS,
                        "authorization, content-type",
                    )
                    .body(Body::empty())
                    .expect("build preflight request"),
            )
            .await
            .expect("serve preflight request");

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get(header::ACCESS_CONTROL_ALLOW_CREDENTIALS)
                .and_then(|v| v.to_str().ok()),
            Some("true")
        );
        let allowed_headers = response
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_HEADERS)
            .and_then(|v| v.to_str().ok())
            .expect("allow-headers header")
            .to_ascii_lowercase();
        assert_ne!(allowed_headers, "*");
        assert!(allowed_headers.contains("authorization"));
        assert!(allowed_headers.contains("content-type"));
        assert!(allowed_headers.contains("accept"));
        assert!(allowed_headers.contains(CSRF_HEADER_NAME));
    }

    #[test]
    fn build_router_fails_closed_on_invalid_origin() {
        let mut config = ServerConfig::from_map(&HashMap::new()).expect("default config");
        config.web_origins = vec!["*".to_string()];
        let err = build_router(AppState::new(config)).expect_err("must reject wildcard origin");
        assert!(matches!(
            err,
            ConfigError::InvalidValue {
                key: "DISPATCH_WEB_ORIGIN",
                ..
            }
        ));
    }

    #[tokio::test]
    async fn global_security_headers_are_set_on_all_responses() {
        let app = test_router();
        for uri in ["/healthz", "/api/v1/meta", "/api/v1/does-not-exist"] {
            let response = app
                .clone()
                .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(
                response
                    .headers()
                    .get(header::X_CONTENT_TYPE_OPTIONS)
                    .and_then(|v| v.to_str().ok()),
                Some("nosniff"),
                "missing nosniff header on {uri}"
            );
            assert_eq!(
                response
                    .headers()
                    .get(header::X_FRAME_OPTIONS)
                    .and_then(|v| v.to_str().ok()),
                Some("DENY"),
                "missing DENY X-Frame-Options header on {uri}"
            );
        }
    }

    #[tokio::test]
    async fn cors_strips_plaintext_http_origins_while_preserving_tauri_under_secure_policy() {
        let mut env = HashMap::new();
        env.insert("OBJECT_STORE_BACKEND".into(), "memory".into());
        env.insert(
            "DISPATCH_PUBLIC_URL".into(),
            "https://dispatch.example.org".into(),
        );
        env.insert(
            "OIDC_REDIRECT_URI".into(),
            "https://dispatch.example.org/api/v1/auth/callback".into(),
        );
        env.insert(
            "DISPATCH_WEB_ORIGIN".into(),
            "http://localhost:5173,http://tauri.localhost:8080,http://tauri.localhost,https://app.example.org,tauri://localhost".into(),
        );

        let config = ServerConfig::from_map(&env).expect("valid secure config");
        let state = AppState::new(config);
        assert_eq!(state.auth.cookie_security(), CookieSecurityPolicy::Secure);
        let app = build_router(state).expect("valid router");

        // Ordinary plaintext http:// web origins must be stripped under Secure cookie policy.
        for stripped in ["http://localhost:5173", "http://tauri.localhost:8080"] {
            let http_res = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri("/api/v1/meta")
                        .header(header::ORIGIN, stripped)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert!(
                http_res
                    .headers()
                    .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                    .is_none(),
                "plaintext http:// origin `{stripped}` must not receive CORS allow-origin under Secure policy"
            );
        }

        // HTTPS, tauri://, and packaged Tauri v2 `http://tauri.localhost` origins remain permitted.
        for allowed in [
            "http://tauri.localhost",
            "https://app.example.org",
            "tauri://localhost",
        ] {
            let res = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri("/api/v1/meta")
                        .header(header::ORIGIN, allowed)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                res.headers()
                    .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                    .and_then(|v| v.to_str().ok()),
                Some(allowed)
            );
        }
    }

    #[tokio::test]
    async fn cors_fails_closed_under_insecure_non_loopback_http_policy() {
        let mut env = HashMap::new();
        env.insert("OBJECT_STORE_BACKEND".into(), "memory".into());
        env.insert(
            "DISPATCH_PUBLIC_URL".into(),
            "http://dispatch.internal:8080".into(),
        );
        env.insert(
            "OIDC_REDIRECT_URI".into(),
            "https://dispatch.example.org/api/v1/auth/callback".into(),
        );
        env.insert(
            "DISPATCH_WEB_ORIGIN".into(),
            "http://dispatch.internal:8080,http://tauri.localhost,https://app.example.org,tauri://localhost".into(),
        );

        let config = ServerConfig::from_map(&env).expect("valid config");
        let state = AppState::new(config);
        assert_eq!(
            state.auth.cookie_security(),
            CookieSecurityPolicy::InsecureNonLoopbackHttp
        );
        let app = build_router(state).expect("valid router");

        for origin in [
            "http://dispatch.internal:8080",
            "http://tauri.localhost",
            "https://app.example.org",
            "tauri://localhost",
        ] {
            let res = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri("/api/v1/meta")
                        .header(header::ORIGIN, origin)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert!(
                res.headers()
                    .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                    .is_none(),
                "origin `{origin}` must be rejected under InsecureNonLoopbackHttp policy"
            );
        }
    }

    #[tokio::test]
    async fn hosts_link_endpoint_is_rate_limited_on_flood() {
        let app = test_router();
        for _ in 0..crate::auth::DEFAULT_AUTH_RATE_LIMIT_BURST {
            let res = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri("/api/v1/hosts/link")
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(r#"{"token":"dpair_invalid"}"#))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
        }

        let throttled = app
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/hosts/link")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"token":"dpair_invalid"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(throttled.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(throttled.headers().get(header::RETRY_AFTER).is_some());
        assert_eq!(
            throttled
                .headers()
                .get(header::X_CONTENT_TYPE_OPTIONS)
                .and_then(|v| v.to_str().ok()),
            Some("nosniff")
        );
        assert_eq!(
            throttled
                .headers()
                .get(header::X_FRAME_OPTIONS)
                .and_then(|v| v.to_str().ok()),
            Some("DENY")
        );
    }
}
