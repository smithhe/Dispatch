//! Private E2E control plane mounted strictly on its own loopback listener (never exposed on
//! the main `dispatch-server` application router).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use dispatch_core::{AgentId, DecisionCard, DecisionCardId, DecisionCardKind, OrgId, TicketId};
use dispatch_server::db::{PendingQuestionRecord, PendingQuestionStatus};
use dispatch_server::owner::OwnerBackend;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::{RwLock, watch};

use crate::ActiveApp;
use crate::harness::{CompactMode, GateWaitOutcome, HarnessController};
use crate::oidc_idp::LoopbackOidcIdp;
use crate::seed::{DEFAULT_AGENT_CODEX_ID, DEFAULT_ORG_ID, DEFAULT_TICKET_ID};

pub type RebuildAppFuture =
    std::pin::Pin<Box<dyn std::future::Future<Output = anyhow::Result<ActiveApp>> + Send>>;

pub type RebuildAppFn = Arc<dyn Fn(bool) -> RebuildAppFuture + Send + Sync>;

pub struct ControlState {
    pub active: Arc<RwLock<ActiveApp>>,
    pub rebuild_app: RebuildAppFn,
    pub idp: LoopbackOidcIdp,
    pub default_subject: String,
    pub next_question_seq: AtomicU64,
}

async fn current_harness(ctrl: &ControlState) -> Arc<HarnessController> {
    Arc::clone(&ctrl.active.read().await.harness)
}

pub async fn start_control_plane(
    state: Arc<ControlState>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> anyhow::Result<(String, tokio::task::JoinHandle<()>)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let url = format!("http://{addr}");

    let router = Router::new()
        .route("/__e2e/reset", post(reset_handler))
        .route("/__e2e/gates/{name}/reached", get(gate_reached_handler))
        .route("/__e2e/gates/{name}/release", post(gate_release_handler))
        .route("/__e2e/gates/{name}/wait", get(gate_wait_handler))
        .route("/__e2e/compact-mode", post(compact_mode_handler))
        .route("/__e2e/oidc/subject", post(oidc_subject_handler))
        .route("/__e2e/harness/calls", get(harness_calls_handler))
        .route(
            "/__e2e/harness/calls/clear",
            post(harness_calls_clear_handler),
        )
        .route("/__e2e/worker/question", post(worker_question_handler))
        .with_state(state);

    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                while !*shutdown_rx.borrow() {
                    if shutdown_rx.changed().await.is_err() {
                        break;
                    }
                }
            })
            .await;
    });

    Ok((url, handle))
}

#[derive(Default, Deserialize)]
struct ResetRequest {
    #[serde(default)]
    clear_sessions: bool,
}

async fn reset_handler(
    State(ctrl): State<Arc<ControlState>>,
    body: Bytes,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let req: ResetRequest = if body.iter().all(u8::is_ascii_whitespace) {
        ResetRequest::default()
    } else {
        serde_json::from_slice(&body).map_err(|err| {
            (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": format!("invalid reset payload: {err}") })),
            )
        })?
    };

    let fresh = (ctrl.rebuild_app)(req.clear_sessions)
        .await
        .map_err(|err| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": format!("failed to reset backend state: {err}") })),
            )
        })?;

    ctrl.idp.reset(&ctrl.default_subject).await;

    // Swap `fresh` into `ctrl.active` FIRST so old lingering turns/gate waits can never
    // contaminate the next test's isolated `HarnessController` or gates.
    let old = {
        let mut guard = ctrl.active.write().await;
        std::mem::replace(&mut *guard, fresh)
    };
    old.harness.reset();
    old.shutdown().await;

    Ok(Json(json!({ "ok": true })))
}

async fn gate_reached_handler(
    State(ctrl): State<Arc<ControlState>>,
    Path(name): Path<String>,
) -> Json<Value> {
    let harness = current_harness(&ctrl).await;
    Json(json!({
        "name": name,
        "reached": harness.gates().is_reached(&name),
        "released": harness.gates().is_released(&name),
        "waiters": harness.gates().waiter_count(&name),
    }))
}

async fn gate_release_handler(
    State(ctrl): State<Arc<ControlState>>,
    Path(name): Path<String>,
) -> Json<Value> {
    let harness = current_harness(&ctrl).await;
    harness.gates().release(&name);
    Json(json!({
        "name": name,
        "released": true,
    }))
}

#[derive(Deserialize)]
struct GateWaitQuery {
    timeout_ms: Option<u64>,
}

async fn gate_wait_handler(
    State(ctrl): State<Arc<ControlState>>,
    Path(name): Path<String>,
    Query(query): Query<GateWaitQuery>,
) -> (StatusCode, Json<Value>) {
    let timeout_ms = query.timeout_ms.unwrap_or(10_000).clamp(1, 60_000);
    let harness = current_harness(&ctrl).await;
    match harness
        .gates()
        .wait_reached(&name, Duration::from_millis(timeout_ms))
        .await
    {
        GateWaitOutcome::Reached => (
            StatusCode::OK,
            Json(json!({ "name": name, "reached": true })),
        ),
        GateWaitOutcome::Cancelled => (
            StatusCode::CONFLICT,
            Json(json!({ "name": name, "reached": false, "cancelled": true })),
        ),
        GateWaitOutcome::TimedOut => (
            StatusCode::REQUEST_TIMEOUT,
            Json(json!({ "name": name, "reached": false })),
        ),
    }
}

#[derive(Deserialize)]
struct CompactModeRequest {
    mode: CompactMode,
}

async fn compact_mode_handler(
    State(ctrl): State<Arc<ControlState>>,
    Json(req): Json<CompactModeRequest>,
) -> Json<Value> {
    let harness = current_harness(&ctrl).await;
    harness.set_compact_mode(req.mode);
    Json(json!({ "mode": req.mode.as_str() }))
}

#[derive(Deserialize)]
struct OidcSubjectRequest {
    subject: String,
}

async fn oidc_subject_handler(
    State(ctrl): State<Arc<ControlState>>,
    Json(req): Json<OidcSubjectRequest>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let trimmed = req.subject.trim();
    if trimmed.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "subject must not be empty" })),
        ));
    }
    ctrl.idp.set_subject(trimmed.to_string()).await;
    Ok(Json(json!({ "subject": trimmed })))
}

async fn harness_calls_handler(State(ctrl): State<Arc<ControlState>>) -> Json<Value> {
    let harness = current_harness(&ctrl).await;
    let calls = harness.calls();
    Json(json!({ "calls": calls }))
}

async fn harness_calls_clear_handler(State(ctrl): State<Arc<ControlState>>) -> Json<Value> {
    let harness = current_harness(&ctrl).await;
    harness.clear_calls();
    Json(json!({ "cleared": true }))
}

#[derive(Deserialize)]
struct CreateWorkerQuestionRequest {
    #[serde(default)]
    org_id: Option<String>,
    #[serde(default)]
    ticket_id: Option<String>,
    #[serde(default)]
    agent_id: Option<String>,
    #[serde(default)]
    title: Option<String>,
    question: String,
    #[serde(default)]
    options: Vec<String>,
}

async fn worker_question_handler(
    State(ctrl): State<Arc<ControlState>>,
    Json(req): Json<CreateWorkerQuestionRequest>,
) -> Result<(StatusCode, Json<Value>), (StatusCode, Json<Value>)> {
    let question_text = req.question.trim();
    if question_text.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "question must not be empty" })),
        ));
    }

    let org_id = OrgId::new(req.org_id.as_deref().unwrap_or(DEFAULT_ORG_ID)).map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "invalid org_id" })),
        )
    })?;
    let ticket_id =
        TicketId::new(req.ticket_id.as_deref().unwrap_or(DEFAULT_TICKET_ID)).map_err(|_| {
            (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "invalid ticket_id" })),
            )
        })?;
    let agent_id = AgentId::new(req.agent_id.as_deref().unwrap_or(DEFAULT_AGENT_CODEX_ID))
        .map_err(|_| {
            (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "invalid agent_id" })),
            )
        })?;

    let (owner_mem, ticket_rec) = {
        let guard = ctrl.active.read().await;
        let ticket = guard
            .owner_backend
            .get_ticket(&org_id, &ticket_id)
            .await
            .map_err(|err| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "error": format!("failed to load ticket: {err}") })),
                )
            })?
            .ok_or_else(|| {
                (
                    StatusCode::NOT_FOUND,
                    Json(json!({ "error": "ticket not found" })),
                )
            })?;
        (Arc::clone(&guard.owner_backend), ticket)
    };

    let seq = ctrl.next_question_seq.fetch_add(1, Ordering::SeqCst);
    let card_id = DecisionCardId::new(format!("card_e2e_q_{seq}")).map_err(|_| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": "failed to build decision card id" })),
        )
    })?;
    let question_id = format!("q_e2e_{seq}");
    let title = req
        .title
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(question_text)
        .to_string();
    let options = if req.options.is_empty() {
        vec!["Approve".to_string(), "Defer".to_string()]
    } else {
        req.options
    };

    let card = DecisionCard::new(
        card_id.clone(),
        org_id.clone(),
        ticket_rec.product_id.clone(),
        title,
        DecisionCardKind::ClarificationQuestion {
            question: question_text.to_string(),
            options: options.clone(),
        },
    )
    .map_err(|err| {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": format!("invalid decision card: {err}") })),
        )
    })?
    .with_context(
        Some(ticket_rec.project_id.clone()),
        Some(ticket_id.clone()),
        Some(agent_id.clone()),
    )
    .map_err(|err| {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": format!("invalid decision card context: {err}") })),
        )
    })?;

    let now = Utc::now();
    owner_mem.seed_decision_card(card).await;
    owner_mem
        .seed_pending_question(PendingQuestionRecord {
            id: question_id.clone(),
            org_id: org_id.clone(),
            product_id: ticket_rec.product_id,
            project_id: Some(ticket_rec.project_id),
            ticket_id: Some(ticket_id.clone()),
            execution_id: None,
            decision_card_id: Some(card_id.clone()),
            asked_by: Some(agent_id),
            question: question_text.to_string(),
            options,
            status: PendingQuestionStatus::Pending,
            answer: None,
            answered_by: None,
            answered_at: None,
            created_at: now,
            updated_at: now,
        })
        .await;

    Ok((
        StatusCode::CREATED,
        Json(json!({
            "question_id": question_id,
            "decision_card_id": card_id,
            "ticket_id": ticket_id,
            "org_id": org_id,
        })),
    ))
}
