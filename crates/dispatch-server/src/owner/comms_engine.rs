//! Async `@mention` multi-agent communication room turn runner, topology authorization
//! orchestrator, Decision Inbox escalation bridge, and live SSE pub/sub engine.
//!
//! Security & safety invariants:
//! - Every agent turn inside a room executes strictly with `ChatAutonomyMode::PlanReadOnly`
//!   (discussion, read-only inspection, and ticket-coordination only).
//! - Every message is bounded to at most 2 `@mentions`, never self-mentions the sender, and
//!   only mentions active participants of the room.
//! - Rooms auto-pause cleanly when reaching `turn_limit` (default 20), and `Continue` extends
//!   by `+10` turns and resumes queued turns.
//! - Ephemeral per-turn `dispatch-mcp` worker tokens are automatically revoked on turn drop.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use chrono::Utc;
use dispatch_core::{
    Agent, AgentId, AgentStatus, COMMS_ROOM_CONTINUE_TURN_INCREMENT, ChatAutonomyMode,
    ChatSessionId, ChatTurnId, CommsError, CommsMessageSenderKind, CommsRoomKind, CommsRoomStatus,
    CommsTurnStatus, CredentialId, DEFAULT_COMMS_ROOM_TURN_LIMIT, DecisionCard, DecisionCardId,
    DecisionCardKind, OrgId, OrgRoster, Organization, RoomId, RoomMessageId, RoomTurnId,
    RosterError, Team, TeamId, validate_comms_mentions, validate_comms_message_content,
    validate_comms_room_title, validate_comms_room_topic, validate_comms_turn_limit,
};
use rand::TryRngCore as _;
use rand::rngs::OsRng;
use serde_json::{Value, json};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, broadcast, mpsc};

use crate::auth::{AuthService, WorkerPrincipal};
use crate::hosts::{HostService, HostSlotAcquireOutcome, effective_agent_host_id};
use crate::runtime::{
    ChatProviderTurnRequest, ChatTurnEvent, HarnessProvider, McpBridgeConfig, RuntimeSecret,
};

use super::OwnerError;
use super::ai::WorkspaceAiService;
use super::backend::{
    AppendChatEventInput, AppendCommsEventInput, AppendCommsMessageInput, ClaimNextCommsTurnResult,
    CommsEventRecord, CommsMessageRecord, CommsParticipantRecord, CommsRoomRecord, CommsTurnRecord,
    CompleteCommsTurnInput, EnqueueCommsTurnInput, NewCommsRoomInput, OwnerBackend,
    format_chat_message_preview,
};
use super::chat_engine::{ChatRuntimeEngine, format_chat_event};
use super::comms_types::{
    CommsEventItem, CommsMessageItem, CommsParticipantItem, CommsParticipantSummary,
    CommsRoomActionResponse, CommsRoomDetailResponse, CommsRoomListResponse, CommsRoomSummary,
    CommsStreamEvent, CommsTurnItem, CreateCommsRoomRequest, InviteCommsParticipantRequest,
    PauseCommsRoomRequest, PostCommsMessageRequest, PostCommsMessageResponse,
    WorkerCloseCommsRoomRequest, WorkerEscalateCommsRoomRequest, WorkerEscalateCommsRoomResponse,
    WorkerOpenCommsRoomRequest, WorkerOpenCommsRoomResponse, WorkerReachableAgentItem,
    WorkerReachableAgentsResponse,
};
use super::service::OwnerService;

const COMMS_ORG_BUS_CAPACITY: usize = 512;
const DEFAULT_MAX_COMMS_STREAMS: usize = 256;
const DEFAULT_ROOM_TURN_TIMEOUT: Duration = Duration::from_secs(120);
const EPHEMERAL_COMMS_MCP_TOKEN_TTL_SECS: i64 = 900;
const MAX_ROOM_HISTORY_MESSAGES: usize = 24;
const MAX_ROOM_HISTORY_MSG_BYTES: usize = 2048;
const MAX_ROOM_LIST_LIMIT: usize = 200;
const DEFAULT_ROOM_LIST_LIMIT: usize = 100;

#[derive(Clone)]
struct ActiveRoomTurnControl {
    turn_id: RoomTurnId,
    provider: Option<Arc<dyn HarnessProvider>>,
    interrupt_flag: Arc<AtomicBool>,
    interrupt_reason: Arc<StdMutex<Option<String>>>,
}

struct RoomSlotGuard {
    slots: Arc<StdMutex<HashSet<(OrgId, RoomId)>>>,
    key: (OrgId, RoomId),
}

impl Drop for RoomSlotGuard {
    fn drop(&mut self) {
        let mut slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        slots.remove(&self.key);
    }
}

struct ActiveRoomTurnGuard {
    active: Arc<StdMutex<HashMap<(OrgId, RoomId), ActiveRoomTurnControl>>>,
    key: (OrgId, RoomId),
}

impl Drop for ActiveRoomTurnGuard {
    fn drop(&mut self) {
        let mut map = self.active.lock().unwrap_or_else(|e| e.into_inner());
        map.remove(&self.key);
    }
}

struct EphemeralCommsTokenGuard {
    auth: AuthService,
    token_id: Option<CredentialId>,
}

impl EphemeralCommsTokenGuard {
    fn new(auth: AuthService, token_id: CredentialId) -> Self {
        Self {
            auth,
            token_id: Some(token_id),
        }
    }

    async fn revoke_now(&mut self) {
        if let Some(id) = self.token_id.take() {
            let _ = self.auth.revoke_worker_token(&id).await;
        }
    }
}

impl Drop for EphemeralCommsTokenGuard {
    fn drop(&mut self) {
        if let Some(id) = self.token_id.take() {
            let auth = self.auth.clone();
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    let _ = auth.revoke_worker_token(&id).await;
                });
            }
        }
    }
}

/// Async multi-agent room coordinator driving `@mention` turns, read-only `PlanReadOnly`
/// harness execution, turn-budget auto-pausing, Decision Inbox escalations, and SSE fan-out.
#[derive(Clone)]
pub struct CommsRuntimeEngine {
    org_bus: broadcast::Sender<CommsStreamEvent>,
    stream_permits: Arc<Semaphore>,
    room_slots: Arc<StdMutex<HashSet<(OrgId, RoomId)>>>,
    active_turns: Arc<StdMutex<HashMap<(OrgId, RoomId), ActiveRoomTurnControl>>>,
    shutting_down: Arc<AtomicBool>,
    turn_timeout: Duration,
}

impl fmt::Debug for CommsRuntimeEngine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CommsRuntimeEngine")
            .field("turn_timeout", &self.turn_timeout)
            .finish()
    }
}

impl Default for CommsRuntimeEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl CommsRuntimeEngine {
    pub fn new() -> Self {
        let (org_bus, _) = broadcast::channel(COMMS_ORG_BUS_CAPACITY);
        Self {
            org_bus,
            stream_permits: Arc::new(Semaphore::new(DEFAULT_MAX_COMMS_STREAMS)),
            room_slots: Arc::new(StdMutex::new(HashSet::new())),
            active_turns: Arc::new(StdMutex::new(HashMap::new())),
            shutting_down: Arc::new(AtomicBool::new(false)),
            turn_timeout: DEFAULT_ROOM_TURN_TIMEOUT,
        }
    }

    pub fn with_turn_timeout(mut self, timeout: Duration) -> Self {
        self.turn_timeout = timeout.max(Duration::from_millis(50));
        self
    }

    pub fn subscribe_org(&self) -> broadcast::Receiver<CommsStreamEvent> {
        self.org_bus.subscribe()
    }

    pub fn try_acquire_stream_permit(&self) -> Result<OwnedSemaphorePermit, OwnerError> {
        Arc::clone(&self.stream_permits)
            .try_acquire_owned()
            .map_err(|_| OwnerError::ServiceUnavailable("live comms stream capacity exceeded"))
    }

    pub fn publish_event(&self, ev: CommsStreamEvent) {
        let _ = self.org_bus.send(ev);
    }

    pub fn shutdown(&self) {
        self.shutting_down.store(true, Ordering::SeqCst);
        let controls: Vec<ActiveRoomTurnControl> = {
            let map = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            map.values().cloned().collect()
        };
        for ctrl in controls {
            ctrl.interrupt_flag.store(true, Ordering::SeqCst);
            if let Ok(mut reason) = ctrl.interrupt_reason.lock() {
                *reason = Some("Server shutting down".to_string());
            }
        }
    }

    /// Requests interruption of the currently running turn in `(org_id, room_id)`, if any.
    pub async fn interrupt_room_turn(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        reason: &str,
    ) -> bool {
        let ctrl = {
            let map = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            map.get(&(org_id.clone(), room_id.clone())).cloned()
        };
        let Some(ctrl) = ctrl else {
            return false;
        };
        ctrl.interrupt_flag.store(true, Ordering::SeqCst);
        if let Ok(mut r) = ctrl.interrupt_reason.lock() {
            *r = Some(reason.to_string());
        }
        if let Some(provider) = ctrl.provider
            && let Ok(chat_sid) = ChatSessionId::new(room_id.as_str())
            && let Ok(chat_tid) = ChatTurnId::new(ctrl.turn_id.as_str())
        {
            let _ = provider.interrupt_turn(&chat_sid, &chat_tid, reason).await;
        }
        true
    }

    /// Recovers stale `running` comms turns after a server restart and restarts drainers for
    /// active rooms with `queued` turns.
    pub async fn recover_stale_turns(
        &self,
        owner: &OwnerService,
        auth: &AuthService,
        ai_service: &WorkspaceAiService,
        chat_runtime: &ChatRuntimeEngine,
        hosts: &HostService,
    ) -> Result<usize, OwnerError> {
        let backend = owner.backend();
        let active = backend.list_active_comms_turns().await?;
        let mut recovered = 0usize;
        let mut rooms_to_wake: Vec<(OrgId, RoomId)> = Vec::new();
        let mut seen: HashSet<(OrgId, RoomId)> = HashSet::new();

        for turn in active {
            let key = (turn.org_id.clone(), turn.room_id.clone());
            match turn.status {
                CommsTurnStatus::Running => {
                    let is_local = {
                        let map = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
                        map.get(&key).is_some_and(|c| c.turn_id == turn.id)
                    };
                    if is_local {
                        continue;
                    }
                    let _ = backend
                        .complete_comms_turn(&CompleteCommsTurnInput {
                            org_id: turn.org_id.clone(),
                            room_id: turn.room_id.clone(),
                            turn_id: turn.id.clone(),
                            status: CommsTurnStatus::Interrupted,
                            error_message: Some("Interrupted by server restart".to_string()),
                        })
                        .await;
                    let _ = self
                        .record_and_publish_event(
                            backend.as_ref(),
                            &turn.org_id,
                            &turn.room_id,
                            Some(turn.id.clone()),
                            "turn_interrupted",
                            json!({
                                "turn_id": turn.id,
                                "target_agent_id": turn.target_agent_id,
                                "reason": "Interrupted by server restart",
                            }),
                        )
                        .await;
                    recovered += 1;
                    if seen.insert(key.clone()) {
                        rooms_to_wake.push(key);
                    }
                }
                CommsTurnStatus::Queued if seen.insert(key.clone()) => {
                    rooms_to_wake.push(key);
                }
                _ => {}
            }
        }

        for (org_id, room_id) in rooms_to_wake {
            if let Ok(Some(room)) = backend.get_comms_room(&org_id, &room_id).await
                && room.status == CommsRoomStatus::Active
            {
                self.ensure_room_worker(
                    owner.clone(),
                    auth.clone(),
                    ai_service.clone(),
                    chat_runtime.clone(),
                    hosts.clone(),
                    org_id,
                    room_id,
                );
            }
        }

        Ok(recovered)
    }

    // -----------------------------------------------------------------------
    // Owner Operations (`/api/v1/comms/*`)
    // -----------------------------------------------------------------------

    pub async fn list_rooms(
        &self,
        owner: &OwnerService,
        requested_org_id: Option<&str>,
        status: Option<CommsRoomStatus>,
        limit: Option<usize>,
    ) -> Result<CommsRoomListResponse, OwnerError> {
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Ok(CommsRoomListResponse {
                org_id: None,
                rooms: Vec::new(),
            });
        };
        let limit = limit
            .unwrap_or(DEFAULT_ROOM_LIST_LIMIT)
            .clamp(1, MAX_ROOM_LIST_LIMIT);
        let backend = owner.backend();
        let rooms = backend
            .list_comms_rooms_for_org(&org_id, status, limit)
            .await?;
        let summaries = self
            .build_room_summaries(backend.as_ref(), &org_id, &rooms)
            .await?;
        Ok(CommsRoomListResponse {
            org_id: Some(org_id),
            rooms: summaries,
        })
    }

    pub async fn get_room_detail(
        &self,
        owner: &OwnerService,
        requested_org_id: Option<&str>,
        room_id: &RoomId,
    ) -> Result<CommsRoomDetailResponse, OwnerError> {
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        self.load_room_detail(owner.backend().as_ref(), &org_id, room_id)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn create_room_as_owner(
        &self,
        owner: &OwnerService,
        auth: &AuthService,
        ai_service: &WorkspaceAiService,
        chat_runtime: &ChatRuntimeEngine,
        hosts: &HostService,
        req: CreateCommsRoomRequest,
    ) -> Result<CommsRoomDetailResponse, OwnerError> {
        let org_id = owner.resolve_required_org(req.org_id.as_ref()).await?;
        let title = validate_comms_room_title(&req.title).map_err(map_comms_err)?;
        let topic = match req.topic.as_deref() {
            Some(raw) => validate_comms_room_topic(raw).map_err(map_comms_err)?,
            None => String::new(),
        };
        let turn_limit = match req.turn_limit {
            Some(lim) => validate_comms_turn_limit(lim).map_err(map_comms_err)?,
            None => DEFAULT_COMMS_ROOM_TURN_LIMIT,
        };

        let mut participant_ids = Vec::new();
        for pid in &req.participant_agent_ids {
            if !participant_ids.contains(pid) {
                participant_ids.push(pid.clone());
            }
        }
        if participant_ids.is_empty() {
            return Err(OwnerError::BadRequest(
                "participant_agent_ids must include at least one active agent",
            ));
        }

        let backend = owner.backend();
        let agents = backend.list_agents_for_org(&org_id).await?;
        let agent_by_id: HashMap<&AgentId, &Agent> = agents.iter().map(|a| (a.id(), a)).collect();

        let mut teams_seen: HashSet<&TeamId> = HashSet::new();
        for pid in &participant_ids {
            let agent = agent_by_id.get(pid).ok_or(OwnerError::NotFound(
                "participant agent not found in organization",
            ))?;
            if agent.status() != AgentStatus::Active {
                return Err(OwnerError::BadRequest(
                    "all room participants must be active agents",
                ));
            }
            teams_seen.insert(agent.team_id());
        }

        let initial_content = match req.initial_message.as_deref() {
            Some(raw) if !raw.trim().is_empty() => {
                Some(validate_comms_message_content(raw).map_err(map_comms_err)?)
            }
            _ => None,
        };
        let mentions = if initial_content.is_some() {
            let deduped =
                validate_comms_mentions(&req.mentioned_agent_ids).map_err(map_comms_err)?;
            for m in &deduped {
                if !participant_ids.contains(m) {
                    return Err(OwnerError::BadRequest(
                        "every mentioned agent must be an active participant in the room",
                    ));
                }
            }
            deduped
        } else {
            if !req.mentioned_agent_ids.is_empty() {
                return Err(OwnerError::BadRequest(
                    "mentioned_agent_ids requires an initial_message",
                ));
            }
            Vec::new()
        };

        let kind = if teams_seen.len() > 1 {
            CommsRoomKind::CrossTeam
        } else {
            CommsRoomKind::IntraTeam
        };
        let now = Utc::now();
        let room_id = RoomId::new(generate_hex_id("room_")?).map_err(|_| OwnerError::Internal)?;
        let room_record = CommsRoomRecord {
            id: room_id.clone(),
            org_id: org_id.clone(),
            title: title.clone(),
            topic: topic.clone(),
            kind,
            status: CommsRoomStatus::Active,
            pause_reason: None,
            created_by_agent_id: None,
            created_by_owner: true,
            parent_chat_session_id: req.parent_chat_session_id.clone(),
            product_id: req.product_id.clone(),
            project_id: req.project_id.clone(),
            ticket_id: req.ticket_id.clone(),
            turn_count: 0,
            turn_limit,
            escalation_card_id: None,
            created_at: now,
            updated_at: now,
            closed_at: None,
        };
        let participants: Vec<CommsParticipantRecord> = participant_ids
            .iter()
            .map(|aid| CommsParticipantRecord {
                room_id: room_id.clone(),
                agent_id: aid.clone(),
                org_id: org_id.clone(),
                invited_by_agent_id: None,
                invited_by_owner: true,
                joined_at: now,
            })
            .collect();

        let (created_room, _) = backend
            .create_comms_room(&NewCommsRoomInput {
                room: room_record,
                participants,
            })
            .await?;

        let _ = self
            .record_and_publish_event(
                backend.as_ref(),
                &org_id,
                &room_id,
                None,
                "room_created",
                json!({
                    "room_id": room_id,
                    "title": created_room.title,
                    "topic": created_room.topic,
                    "kind": created_room.kind,
                    "created_by_owner": true,
                    "participant_agent_ids": participant_ids,
                }),
            )
            .await;

        if let Some(content) = initial_content {
            let _ = self
                .post_message_internal(
                    owner,
                    auth,
                    ai_service,
                    chat_runtime,
                    hosts,
                    &org_id,
                    &room_id,
                    CommsMessageSenderKind::Owner,
                    None,
                    content,
                    mentions,
                    true,
                )
                .await?;
        }

        self.load_room_detail(backend.as_ref(), &org_id, &room_id)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn post_message_as_owner(
        &self,
        owner: &OwnerService,
        auth: &AuthService,
        ai_service: &WorkspaceAiService,
        chat_runtime: &ChatRuntimeEngine,
        hosts: &HostService,
        requested_org_id: Option<&str>,
        room_id: &RoomId,
        req: PostCommsMessageRequest,
    ) -> Result<PostCommsMessageResponse, OwnerError> {
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        let content = validate_comms_message_content(&req.content).map_err(map_comms_err)?;
        let mentions = validate_comms_mentions(&req.mentioned_agent_ids).map_err(map_comms_err)?;
        self.post_message_internal(
            owner,
            auth,
            ai_service,
            chat_runtime,
            hosts,
            &org_id,
            room_id,
            CommsMessageSenderKind::Owner,
            None,
            content,
            mentions,
            true,
        )
        .await
    }

    pub async fn pause_room_as_owner(
        &self,
        owner: &OwnerService,
        requested_org_id: Option<&str>,
        room_id: &RoomId,
        req: PauseCommsRoomRequest,
    ) -> Result<CommsRoomActionResponse, OwnerError> {
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        let reason = req
            .reason
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("Paused by owner")
            .chars()
            .take(500)
            .collect::<String>();

        let backend = owner.backend();
        let Some(updated) = backend
            .pause_comms_room(&org_id, room_id, CommsRoomStatus::Paused, &reason, None)
            .await?
        else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        let interrupted = self.interrupt_room_turn(&org_id, room_id, &reason).await;
        let _ = self
            .record_and_publish_event(
                backend.as_ref(),
                &org_id,
                room_id,
                None,
                "room_paused",
                json!({
                    "room_id": room_id,
                    "status": updated.status,
                    "pause_reason": updated.pause_reason,
                    "turn_count": updated.turn_count,
                    "turn_limit": updated.turn_limit,
                }),
            )
            .await;

        let summary = self
            .build_single_room_summary(backend.as_ref(), &org_id, &updated)
            .await?;
        Ok(CommsRoomActionResponse {
            room: summary,
            interrupted_active_turn: interrupted,
            cancelled_queued_turns: 0,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn continue_room_as_owner(
        &self,
        owner: &OwnerService,
        auth: &AuthService,
        ai_service: &WorkspaceAiService,
        chat_runtime: &ChatRuntimeEngine,
        hosts: &HostService,
        requested_org_id: Option<&str>,
        room_id: &RoomId,
    ) -> Result<CommsRoomActionResponse, OwnerError> {
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        let backend = owner.backend();
        let Some(updated) = backend
            .continue_comms_room(&org_id, room_id, COMMS_ROOM_CONTINUE_TURN_INCREMENT)
            .await?
        else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        let _ = self
            .record_and_publish_event(
                backend.as_ref(),
                &org_id,
                room_id,
                None,
                "room_continued",
                json!({
                    "room_id": room_id,
                    "status": updated.status,
                    "turn_count": updated.turn_count,
                    "turn_limit": updated.turn_limit,
                }),
            )
            .await;

        self.ensure_room_worker(
            owner.clone(),
            auth.clone(),
            ai_service.clone(),
            chat_runtime.clone(),
            hosts.clone(),
            org_id.clone(),
            room_id.clone(),
        );

        let summary = self
            .build_single_room_summary(backend.as_ref(), &org_id, &updated)
            .await?;
        Ok(CommsRoomActionResponse {
            room: summary,
            interrupted_active_turn: false,
            cancelled_queued_turns: 0,
        })
    }

    pub async fn close_room_as_owner(
        &self,
        owner: &OwnerService,
        requested_org_id: Option<&str>,
        room_id: &RoomId,
    ) -> Result<CommsRoomActionResponse, OwnerError> {
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        self.close_room_internal(
            owner.backend().as_ref(),
            &org_id,
            room_id,
            "Closed by owner",
        )
        .await
    }

    pub async fn invite_participant_as_owner(
        &self,
        owner: &OwnerService,
        requested_org_id: Option<&str>,
        room_id: &RoomId,
        req: InviteCommsParticipantRequest,
    ) -> Result<CommsParticipantItem, OwnerError> {
        let Some((org_id, _)) = owner.resolve_org(requested_org_id).await? else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        let backend = owner.backend();
        let Some(_room) = backend.get_comms_room(&org_id, room_id).await? else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        let agents = backend.list_agents_for_org(&org_id).await?;
        let teams = backend.list_teams_for_org(&org_id).await?;
        let invitee = agents
            .iter()
            .find(|a| a.id() == &req.agent_id)
            .ok_or(OwnerError::NotFound("agent not found in organization"))?;
        if invitee.status() != AgentStatus::Active {
            return Err(OwnerError::BadRequest(
                "only active agents can be invited to a room",
            ));
        }

        let existing = backend.list_comms_participants(&org_id, room_id).await?;
        let upgrade_to_cross_team = existing.iter().any(|p| {
            agents
                .iter()
                .find(|a| a.id() == &p.agent_id)
                .is_some_and(|a| a.team_id() != invitee.team_id())
        });

        let added = backend
            .add_comms_participant(
                &CommsParticipantRecord {
                    room_id: room_id.clone(),
                    agent_id: req.agent_id.clone(),
                    org_id: org_id.clone(),
                    invited_by_agent_id: None,
                    invited_by_owner: true,
                    joined_at: Utc::now(),
                },
                upgrade_to_cross_team,
            )
            .await?;

        let _ = self
            .record_and_publish_event(
                backend.as_ref(),
                &org_id,
                room_id,
                None,
                "participant_invited",
                json!({
                    "room_id": room_id,
                    "agent_id": added.agent_id,
                    "agent_name": invitee.name(),
                    "invited_by_owner": true,
                }),
            )
            .await;

        Ok(format_participant_item(&added, &agents, &teams))
    }

    // -----------------------------------------------------------------------
    // Worker Operations (`/api/v1/worker/comms/*`)
    // -----------------------------------------------------------------------

    pub async fn list_reachable_agents_for_worker(
        &self,
        owner: &OwnerService,
        worker: &WorkerPrincipal,
    ) -> Result<WorkerReachableAgentsResponse, OwnerError> {
        let backend = owner.backend();
        let (roster, teams, _agents) =
            load_org_roster_snapshot(backend.as_ref(), &worker.org_id).await?;
        let requester = roster.agent(&worker.agent_id).ok_or(OwnerError::Forbidden(
            "authenticated agent not found in roster",
        ))?;
        let reachable = roster
            .reachable_agents_for(&worker.agent_id)
            .map_err(map_comms_roster_err)?;
        let team_name_by_id: HashMap<&TeamId, &str> =
            teams.iter().map(|t| (t.id(), t.name())).collect();

        let contacts = reachable
            .into_iter()
            .map(|target| {
                let relationship = if target.team_id() == requester.team_id() {
                    if roster.is_team_lead(target.id()) {
                        "team_lead"
                    } else {
                        "teammate"
                    }
                } else if requester.reports_to() == Some(target.id()) {
                    "direct_manager"
                } else if target.reports_to() == Some(requester.id()) {
                    "direct_report"
                } else if roster.is_team_lead(target.id()) {
                    "other_team_lead"
                } else {
                    "reporting_subtree"
                };
                WorkerReachableAgentItem {
                    agent_id: target.id().clone(),
                    name: target.name().to_string(),
                    role: target.role().to_string(),
                    team_id: target.team_id().clone(),
                    team_name: team_name_by_id
                        .get(target.team_id())
                        .copied()
                        .unwrap_or_else(|| target.team_id().as_str())
                        .to_string(),
                    is_team_lead: roster.is_team_lead(target.id()),
                    relationship: relationship.to_string(),
                }
            })
            .collect();

        Ok(WorkerReachableAgentsResponse {
            requester_agent_id: worker.agent_id.clone(),
            requester_team_id: requester.team_id().clone(),
            is_team_lead: roster.is_team_lead(&worker.agent_id),
            is_executive: roster.is_executive(&worker.agent_id),
            can_open_cross_team_room: roster.can_bridge_cross_team(&worker.agent_id),
            contacts,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn open_room_as_worker(
        &self,
        owner: &OwnerService,
        auth: &AuthService,
        ai_service: &WorkspaceAiService,
        chat_runtime: &ChatRuntimeEngine,
        hosts: &HostService,
        worker: &WorkerPrincipal,
        req: WorkerOpenCommsRoomRequest,
    ) -> Result<WorkerOpenCommsRoomResponse, OwnerError> {
        let title = validate_comms_room_title(&req.title).map_err(map_comms_err)?;
        let topic = match req.topic.as_deref() {
            Some(raw) => validate_comms_room_topic(raw).map_err(map_comms_err)?,
            None => String::new(),
        };
        let initial_content =
            validate_comms_message_content(&req.initial_message).map_err(map_comms_err)?;
        let mentions = validate_comms_mentions(&req.mentioned_agent_ids).map_err(map_comms_err)?;

        let backend = owner.backend();
        let (roster, teams, agents) =
            load_org_roster_snapshot(backend.as_ref(), &worker.org_id).await?;
        let kind = roster
            .authorize_open_room(&worker.agent_id, &req.participant_agent_ids)
            .map_err(map_comms_roster_err)?;

        // Build deduplicated participant list always starting with creator.
        let mut participant_ids = vec![worker.agent_id.clone()];
        for pid in &req.participant_agent_ids {
            if !participant_ids.contains(pid) {
                participant_ids.push(pid.clone());
            }
        }
        for m in &mentions {
            if !participant_ids.contains(m) {
                return Err(OwnerError::BadRequest(
                    "every mentioned agent must be an active participant in the room",
                ));
            }
        }

        // Validate optional parent chat session belongs to same org and worker agent.
        let parent_chat_session = if let Some(ref parent_sid) = req.parent_chat_session_id {
            let session = backend
                .get_chat_session(&worker.org_id, parent_sid)
                .await?
                .ok_or(OwnerError::NotFound("parent chat session not found"))?;
            if session.agent_id != worker.agent_id {
                return Err(OwnerError::Forbidden(
                    "cannot link comms room to another agent's chat session",
                ));
            }
            Some(session)
        } else {
            None
        };

        let now = Utc::now();
        let room_id = RoomId::new(generate_hex_id("room_")?).map_err(|_| OwnerError::Internal)?;
        let room_record = CommsRoomRecord {
            id: room_id.clone(),
            org_id: worker.org_id.clone(),
            title: title.clone(),
            topic: topic.clone(),
            kind,
            status: CommsRoomStatus::Active,
            pause_reason: None,
            created_by_agent_id: Some(worker.agent_id.clone()),
            created_by_owner: false,
            parent_chat_session_id: req.parent_chat_session_id.clone(),
            product_id: req.product_id.clone(),
            project_id: req.project_id.clone(),
            ticket_id: req.ticket_id.clone(),
            turn_count: 0,
            turn_limit: DEFAULT_COMMS_ROOM_TURN_LIMIT,
            escalation_card_id: None,
            created_at: now,
            updated_at: now,
            closed_at: None,
        };
        let participants: Vec<CommsParticipantRecord> = participant_ids
            .iter()
            .map(|aid| CommsParticipantRecord {
                room_id: room_id.clone(),
                agent_id: aid.clone(),
                org_id: worker.org_id.clone(),
                invited_by_agent_id: if aid == &worker.agent_id {
                    None
                } else {
                    Some(worker.agent_id.clone())
                },
                invited_by_owner: false,
                joined_at: now,
            })
            .collect();

        let (created_room, created_participants) = backend
            .create_comms_room(&NewCommsRoomInput {
                room: room_record,
                participants,
            })
            .await?;

        let _ = self
            .record_and_publish_event(
                backend.as_ref(),
                &worker.org_id,
                &room_id,
                None,
                "room_created",
                json!({
                    "room_id": room_id,
                    "title": created_room.title,
                    "topic": created_room.topic,
                    "kind": created_room.kind,
                    "created_by_agent_id": worker.agent_id,
                    "created_by_owner": false,
                    "parent_chat_session_id": created_room.parent_chat_session_id,
                    "participant_agent_ids": participant_ids,
                }),
            )
            .await;

        // Emit jump-link telemetry event onto the parent `/chat` session so personal `/chat`
        // renders a compact jump chip to `/comms?room=<id>`.
        let mut parent_chat_linked = false;
        if let Some(parent_session) = parent_chat_session {
            let link_event = ChatTurnEvent::CommsRoomOpened {
                room_id: room_id.clone(),
                title: title.clone(),
                topic: topic.clone(),
                participant_agent_ids: participant_ids.clone(),
            };
            if let Ok(persisted) = backend
                .append_chat_event(&AppendChatEventInput {
                    org_id: worker.org_id.clone(),
                    session_id: parent_session.id.clone(),
                    turn_id: None,
                    event_type: link_event.kind().as_str().to_string(),
                    payload_json: link_event.to_payload_json(),
                    mark_needs_attention: false,
                })
                .await
            {
                let item = format_chat_event(persisted);
                chat_runtime.publish_comms_room_opened(&parent_session, &item);
                parent_chat_linked = true;
            }
        }

        let posted = self
            .post_message_internal(
                owner,
                auth,
                ai_service,
                chat_runtime,
                hosts,
                &worker.org_id,
                &room_id,
                CommsMessageSenderKind::Agent,
                Some(worker.agent_id.clone()),
                initial_content,
                mentions,
                false,
            )
            .await?;

        let participant_items = created_participants
            .iter()
            .map(|p| format_participant_item(p, &agents, &teams))
            .collect();

        Ok(WorkerOpenCommsRoomResponse {
            room: posted.room,
            participants: participant_items,
            initial_message: posted.message,
            enqueued_turns: posted.enqueued_turns,
            parent_chat_linked,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn post_message_as_worker(
        &self,
        owner: &OwnerService,
        auth: &AuthService,
        ai_service: &WorkspaceAiService,
        chat_runtime: &ChatRuntimeEngine,
        hosts: &HostService,
        worker: &WorkerPrincipal,
        room_id: &RoomId,
        req: PostCommsMessageRequest,
    ) -> Result<PostCommsMessageResponse, OwnerError> {
        let content = validate_comms_message_content(&req.content).map_err(map_comms_err)?;
        let mentions = validate_comms_mentions(&req.mentioned_agent_ids).map_err(map_comms_err)?;

        let backend = owner.backend();
        let Some(_room) = backend.get_comms_room(&worker.org_id, room_id).await? else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        let Some(agent) = backend.get_agent(&worker.org_id, &worker.agent_id).await? else {
            return Err(OwnerError::Forbidden("authenticated agent not found"));
        };
        if agent.status() != AgentStatus::Active {
            return Err(OwnerError::Forbidden("authenticated agent is not active"));
        }
        let participants = backend
            .list_comms_participants(&worker.org_id, room_id)
            .await?;
        if !participants.iter().any(|p| p.agent_id == worker.agent_id) {
            return Err(OwnerError::Forbidden(
                "agent is not a participant in this room",
            ));
        }

        self.post_message_internal(
            owner,
            auth,
            ai_service,
            chat_runtime,
            hosts,
            &worker.org_id,
            room_id,
            CommsMessageSenderKind::Agent,
            Some(worker.agent_id.clone()),
            content,
            mentions,
            false,
        )
        .await
    }

    pub async fn invite_participant_as_worker(
        &self,
        owner: &OwnerService,
        worker: &WorkerPrincipal,
        room_id: &RoomId,
        req: InviteCommsParticipantRequest,
    ) -> Result<CommsParticipantItem, OwnerError> {
        let backend = owner.backend();
        let Some(room) = backend.get_comms_room(&worker.org_id, room_id).await? else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        if room.status.is_closed() {
            return Err(OwnerError::Conflict(
                "cannot invite participants to a closed room",
            ));
        }

        let (roster, teams, agents) =
            load_org_roster_snapshot(backend.as_ref(), &worker.org_id).await?;
        let existing = backend
            .list_comms_participants(&worker.org_id, room_id)
            .await?;
        let current_set: BTreeSet<AgentId> = existing.iter().map(|p| p.agent_id.clone()).collect();

        roster
            .authorize_invite_to_room(&worker.agent_id, &current_set, &req.agent_id)
            .map_err(map_comms_roster_err)?;

        let invitee = agents
            .iter()
            .find(|a| a.id() == &req.agent_id)
            .ok_or(OwnerError::NotFound("agent not found in organization"))?;
        let upgrade_to_cross_team = existing.iter().any(|p| {
            agents
                .iter()
                .find(|a| a.id() == &p.agent_id)
                .is_some_and(|a| a.team_id() != invitee.team_id())
        });

        let added = backend
            .add_comms_participant(
                &CommsParticipantRecord {
                    room_id: room_id.clone(),
                    agent_id: req.agent_id.clone(),
                    org_id: worker.org_id.clone(),
                    invited_by_agent_id: Some(worker.agent_id.clone()),
                    invited_by_owner: false,
                    joined_at: Utc::now(),
                },
                upgrade_to_cross_team,
            )
            .await?;

        let _ = self
            .record_and_publish_event(
                backend.as_ref(),
                &worker.org_id,
                room_id,
                None,
                "participant_invited",
                json!({
                    "room_id": room_id,
                    "agent_id": added.agent_id,
                    "agent_name": invitee.name(),
                    "invited_by_agent_id": worker.agent_id,
                    "invited_by_owner": false,
                }),
            )
            .await;

        Ok(format_participant_item(&added, &agents, &teams))
    }

    pub async fn escalate_room_as_worker(
        &self,
        owner: &OwnerService,
        worker: &WorkerPrincipal,
        room_id: &RoomId,
        req: WorkerEscalateCommsRoomRequest,
    ) -> Result<WorkerEscalateCommsRoomResponse, OwnerError> {
        let reason = req.reason.trim();
        if reason.is_empty() || reason.contains('\0') {
            return Err(OwnerError::BadRequest(
                "escalation reason must not be empty",
            ));
        }
        let reason_bounded: String = reason.chars().take(1000).collect();

        let question_text = req
            .question
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(reason_bounded.as_str())
            .chars()
            .take(1000)
            .collect::<String>();

        let mut cleaned_options = Vec::new();
        for opt in &req.options {
            let trimmed = opt.trim();
            if !trimmed.is_empty() && !trimmed.contains('\0') {
                cleaned_options.push(trimmed.chars().take(160).collect::<String>());
            }
        }
        if cleaned_options.len() > 8 {
            return Err(OwnerError::BadRequest(
                "escalation may specify at most 8 options",
            ));
        }

        let backend = owner.backend();
        let Some(room) = backend.get_comms_room(&worker.org_id, room_id).await? else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        if room.status.is_closed() {
            return Err(OwnerError::Conflict("cannot escalate a closed room"));
        }
        let participants = backend
            .list_comms_participants(&worker.org_id, room_id)
            .await?;
        if !participants.iter().any(|p| p.agent_id == worker.agent_id) {
            return Err(OwnerError::Forbidden(
                "agent is not a participant in this room",
            ));
        }

        // Resolve a product for Decision Inbox card routing (preferring room.product_id, then
        // first active product in the org).
        let target_product_id = match room.product_id.clone() {
            Some(pid) => Some(pid),
            None => {
                let products = backend.list_products_for_org(&worker.org_id).await?;
                products
                    .iter()
                    .find(|p| !p.product.status().is_archived())
                    .or_else(|| products.first())
                    .map(|p| p.product.id().clone())
            }
        };

        let escalation_card_id = if let Some(product_id) = target_product_id {
            let card_id =
                DecisionCardId::new(generate_hex_id("card_")?).map_err(|_| OwnerError::Internal)?;
            let card_title = format!("Room Escalation: {}", room.title)
                .chars()
                .take(160)
                .collect::<String>();
            let card = DecisionCard::new(
                card_id.clone(),
                worker.org_id.clone(),
                product_id,
                card_title,
                DecisionCardKind::ClarificationQuestion {
                    question: question_text.clone(),
                    options: cleaned_options.clone(),
                },
            )
            .map_err(|_| OwnerError::BadRequest("invalid escalation decision card"))?
            .with_context(
                room.project_id.clone(),
                room.ticket_id.clone(),
                Some(worker.agent_id.clone()),
            )
            .map_err(|_| OwnerError::Internal)?;

            let inbox_metadata = json!({
                "source": "agent_comms_room",
                "comms_room_id": room_id,
                "comms_room_title": room.title,
                "comms_room_url": format!("/comms?room={}", room_id.as_str()),
                "escalated_by_agent_id": worker.agent_id,
                "why_you": reason_bounded,
                "after_your_answer": format!("Reply or resume room {} in /comms?room={}", room.title, room_id.as_str()),
            });

            backend
                .create_decision_card_with_metadata(&card, &inbox_metadata)
                .await?;
            Some(card_id)
        } else {
            None
        };

        let Some(updated) = backend
            .pause_comms_room(
                &worker.org_id,
                room_id,
                CommsRoomStatus::NeedsOwnerInput,
                &reason_bounded,
                escalation_card_id.as_ref(),
            )
            .await?
        else {
            return Err(OwnerError::NotFound("comms room not found"));
        };

        let _ = self
            .record_and_publish_event(
                backend.as_ref(),
                &worker.org_id,
                room_id,
                None,
                "room_escalated",
                json!({
                    "room_id": room_id,
                    "status": updated.status,
                    "pause_reason": updated.pause_reason,
                    "escalated_by_agent_id": worker.agent_id,
                    "escalation_card_id": escalation_card_id,
                }),
            )
            .await;

        let summary = self
            .build_single_room_summary(backend.as_ref(), &worker.org_id, &updated)
            .await?;
        Ok(WorkerEscalateCommsRoomResponse {
            room: summary,
            escalation_card_id,
        })
    }

    pub async fn close_room_as_worker(
        &self,
        owner: &OwnerService,
        worker: &WorkerPrincipal,
        room_id: &RoomId,
        req: WorkerCloseCommsRoomRequest,
    ) -> Result<CommsRoomActionResponse, OwnerError> {
        let backend = owner.backend();
        let Some(_room) = backend.get_comms_room(&worker.org_id, room_id).await? else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        let participants = backend
            .list_comms_participants(&worker.org_id, room_id)
            .await?;
        if !participants.iter().any(|p| p.agent_id == worker.agent_id) {
            return Err(OwnerError::Forbidden(
                "agent is not a participant in this room",
            ));
        }

        if let Some(summary) = req
            .summary
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let valid_summary = validate_comms_message_content(summary).map_err(map_comms_err)?;
            let msg_id =
                RoomMessageId::new(generate_hex_id("rmsg_")?).map_err(|_| OwnerError::Internal)?;
            let _ = backend
                .append_comms_message(&AppendCommsMessageInput {
                    id: msg_id,
                    org_id: worker.org_id.clone(),
                    room_id: room_id.clone(),
                    sender_kind: CommsMessageSenderKind::Agent,
                    sender_agent_id: Some(worker.agent_id.clone()),
                    content: valid_summary,
                    mentioned_agent_ids: Vec::new(),
                    model: None,
                    tool_summary_json: None,
                    resume_from_owner_input: false,
                })
                .await;
        }

        self.close_room_internal(
            backend.as_ref(),
            &worker.org_id,
            room_id,
            &format!("Closed by {}", worker.agent_id),
        )
        .await
    }

    // -----------------------------------------------------------------------
    // Internal Message / Turn Enqueueing & Background Turn Runner
    // -----------------------------------------------------------------------

    #[allow(clippy::too_many_arguments)]
    async fn post_message_internal(
        &self,
        owner: &OwnerService,
        auth: &AuthService,
        ai_service: &WorkspaceAiService,
        chat_runtime: &ChatRuntimeEngine,
        hosts: &HostService,
        org_id: &OrgId,
        room_id: &RoomId,
        sender_kind: CommsMessageSenderKind,
        sender_agent_id: Option<AgentId>,
        content: String,
        mentions: Vec<AgentId>,
        resume_from_owner_input: bool,
    ) -> Result<PostCommsMessageResponse, OwnerError> {
        let backend = owner.backend();
        let Some(existing_room) = backend.get_comms_room(org_id, room_id).await? else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        let was_needs_owner_input = existing_room.status == CommsRoomStatus::NeedsOwnerInput;

        let participants = backend.list_comms_participants(org_id, room_id).await?;
        let agents = backend.list_agents_for_org(org_id).await?;
        let agent_by_id: HashMap<&AgentId, &Agent> = agents.iter().map(|a| (a.id(), a)).collect();

        // Validate every mentioned agent is an active participant, and drop self-mentions so an
        // agent never triggers a turn on itself.
        let mut target_mentions = Vec::with_capacity(mentions.len());
        for mentioned_id in &mentions {
            if sender_agent_id.as_ref() == Some(mentioned_id) {
                continue;
            }
            if !participants.iter().any(|p| &p.agent_id == mentioned_id) {
                return Err(OwnerError::BadRequest(
                    "every mentioned agent must be an active participant in the room",
                ));
            }
            let target_agent = agent_by_id
                .get(mentioned_id)
                .ok_or(OwnerError::NotFound("mentioned agent not found"))?;
            if target_agent.status() != AgentStatus::Active {
                return Err(OwnerError::Conflict(
                    "mentioned participant is paused or disabled",
                ));
            }
            target_mentions.push(mentioned_id.clone());
        }

        let (safe_content, _) = ai_service.redact_text(&content);
        let msg_id =
            RoomMessageId::new(generate_hex_id("rmsg_")?).map_err(|_| OwnerError::Internal)?;
        let (mut room, message) = backend
            .append_comms_message(&AppendCommsMessageInput {
                id: msg_id,
                org_id: org_id.clone(),
                room_id: room_id.clone(),
                sender_kind,
                sender_agent_id: sender_agent_id.clone(),
                content: safe_content,
                mentioned_agent_ids: target_mentions.clone(),
                model: None,
                tool_summary_json: None,
                resume_from_owner_input,
            })
            .await?;

        if was_needs_owner_input && room.status == CommsRoomStatus::Active {
            let _ = self
                .record_and_publish_event(
                    backend.as_ref(),
                    org_id,
                    room_id,
                    None,
                    "room_resumed",
                    json!({
                        "room_id": room_id,
                        "status": room.status,
                        "resumed_by": "owner_message",
                    }),
                )
                .await;
        }

        let msg_item = format_message_item(&message, &agents);
        let _ = self
            .record_and_publish_event(
                backend.as_ref(),
                org_id,
                room_id,
                None,
                "message_posted",
                json!({
                    "message": msg_item,
                }),
            )
            .await;

        let mut enqueued_records = Vec::new();
        let mut auto_paused = false;

        if !target_mentions.is_empty() {
            let mut turn_inputs = Vec::with_capacity(target_mentions.len());
            for target_id in &target_mentions {
                let tid = RoomTurnId::new(generate_hex_id("rturn_")?)
                    .map_err(|_| OwnerError::Internal)?;
                turn_inputs.push(EnqueueCommsTurnInput {
                    id: tid,
                    org_id: org_id.clone(),
                    room_id: room_id.clone(),
                    target_agent_id: target_id.clone(),
                    triggered_by_message_id: message.id.clone(),
                });
            }
            enqueued_records = backend.enqueue_comms_turns(&turn_inputs).await?;

            // If room is already at its turn budget, auto-pause immediately (leaving newly
            // queued turns ready for `Continue (+10)` to resume!).
            if room.turn_count >= room.turn_limit {
                let pause_reason = format!(
                    "Turn limit reached ({} turns). Continue (+{} turns) or Close.",
                    room.turn_limit, COMMS_ROOM_CONTINUE_TURN_INCREMENT
                );
                if let Some(paused) = backend
                    .pause_comms_room(
                        org_id,
                        room_id,
                        CommsRoomStatus::Paused,
                        &pause_reason,
                        None,
                    )
                    .await?
                {
                    room = paused;
                    auto_paused = true;
                    let _ = self
                        .record_and_publish_event(
                            backend.as_ref(),
                            org_id,
                            room_id,
                            None,
                            "room_paused",
                            json!({
                                "room_id": room_id,
                                "status": room.status,
                                "pause_reason": room.pause_reason,
                                "turn_count": room.turn_count,
                                "turn_limit": room.turn_limit,
                            }),
                        )
                        .await;
                }
            } else {
                self.ensure_room_worker(
                    owner.clone(),
                    auth.clone(),
                    ai_service.clone(),
                    chat_runtime.clone(),
                    hosts.clone(),
                    org_id.clone(),
                    room_id.clone(),
                );
            }
        }

        let summary = self
            .build_single_room_summary(backend.as_ref(), org_id, &room)
            .await?;
        let enqueued_turns = enqueued_records
            .iter()
            .map(|t| format_turn_item(t, &agents))
            .collect();

        Ok(PostCommsMessageResponse {
            room: summary,
            message: msg_item,
            enqueued_turns,
            auto_paused,
        })
    }

    async fn close_room_internal(
        &self,
        backend: &dyn OwnerBackend,
        org_id: &OrgId,
        room_id: &RoomId,
        reason: &str,
    ) -> Result<CommsRoomActionResponse, OwnerError> {
        let Some((closed_room, cancelled_queued)) =
            backend.close_comms_room(org_id, room_id).await?
        else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        let interrupted = self.interrupt_room_turn(org_id, room_id, reason).await;
        let _ = self
            .record_and_publish_event(
                backend,
                org_id,
                room_id,
                None,
                "room_closed",
                json!({
                    "room_id": room_id,
                    "status": closed_room.status,
                    "reason": reason,
                    "cancelled_queued_turns": cancelled_queued,
                }),
            )
            .await;

        let summary = self
            .build_single_room_summary(backend, org_id, &closed_room)
            .await?;
        Ok(CommsRoomActionResponse {
            room: summary,
            interrupted_active_turn: interrupted,
            cancelled_queued_turns: cancelled_queued,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn ensure_room_worker(
        &self,
        owner: OwnerService,
        auth: AuthService,
        ai_service: WorkspaceAiService,
        chat_runtime: ChatRuntimeEngine,
        hosts: HostService,
        org_id: OrgId,
        room_id: RoomId,
    ) {
        if self.shutting_down.load(Ordering::SeqCst) {
            return;
        }
        let key = (org_id.clone(), room_id.clone());
        {
            let mut slots = self.room_slots.lock().unwrap_or_else(|e| e.into_inner());
            if !slots.insert(key.clone()) {
                return;
            }
        }
        let engine = self.clone();
        tokio::spawn(async move {
            let _guard = RoomSlotGuard {
                slots: Arc::clone(&engine.room_slots),
                key,
            };
            engine
                .drain_room_turns(
                    owner,
                    auth,
                    ai_service,
                    chat_runtime,
                    hosts,
                    org_id,
                    room_id,
                )
                .await;
        });
    }

    #[allow(clippy::too_many_arguments)]
    async fn drain_room_turns(
        &self,
        owner: OwnerService,
        auth: AuthService,
        ai_service: WorkspaceAiService,
        chat_runtime: ChatRuntimeEngine,
        hosts: HostService,
        org_id: OrgId,
        room_id: RoomId,
    ) {
        let backend = owner.backend();
        loop {
            if self.shutting_down.load(Ordering::SeqCst) {
                break;
            }
            match backend
                .claim_next_queued_comms_turn(&org_id, &room_id)
                .await
            {
                Ok(ClaimNextCommsTurnResult::Claimed { room, turn }) => {
                    self.execute_claimed_turn(
                        &owner,
                        &auth,
                        &ai_service,
                        &chat_runtime,
                        &hosts,
                        room,
                        turn,
                    )
                    .await;
                }
                Ok(ClaimNextCommsTurnResult::TurnLimitReached { room }) => {
                    let _ = self
                        .record_and_publish_event(
                            backend.as_ref(),
                            &org_id,
                            &room_id,
                            None,
                            "room_paused",
                            json!({
                                "room_id": room_id,
                                "status": room.status,
                                "pause_reason": room.pause_reason,
                                "turn_count": room.turn_count,
                                "turn_limit": room.turn_limit,
                            }),
                        )
                        .await;
                    break;
                }
                Ok(ClaimNextCommsTurnResult::NotActive | ClaimNextCommsTurnResult::Empty) => {
                    break;
                }
                Err(err) => {
                    tracing::warn!(
                        org_id = %org_id,
                        room_id = %room_id,
                        error = ?err,
                        "comms room worker failed claiming next queued turn"
                    );
                    break;
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_claimed_turn(
        &self,
        owner: &OwnerService,
        auth: &AuthService,
        ai_service: &WorkspaceAiService,
        chat_runtime: &ChatRuntimeEngine,
        hosts: &HostService,
        room: CommsRoomRecord,
        turn: CommsTurnRecord,
    ) {
        let backend = owner.backend();
        let org_id = &room.org_id;
        let room_id = &room.id;

        let interrupt_flag = Arc::new(AtomicBool::new(false));
        let interrupt_reason: Arc<StdMutex<Option<String>>> = Arc::new(StdMutex::new(None));
        let key = (org_id.clone(), room_id.clone());
        {
            let mut active = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            active.insert(
                key.clone(),
                ActiveRoomTurnControl {
                    turn_id: turn.id.clone(),
                    provider: None,
                    interrupt_flag: Arc::clone(&interrupt_flag),
                    interrupt_reason: Arc::clone(&interrupt_reason),
                },
            );
        }
        let _active_guard = ActiveRoomTurnGuard {
            active: Arc::clone(&self.active_turns),
            key: key.clone(),
        };

        let Some(agent) = backend
            .get_agent(org_id, &turn.target_agent_id)
            .await
            .ok()
            .flatten()
        else {
            self.finish_turn(
                backend.as_ref(),
                org_id,
                room_id,
                &turn,
                CommsTurnStatus::Cancelled,
                Some("Target agent no longer exists".to_string()),
                "turn_cancelled",
            )
            .await;
            return;
        };

        if agent.status() != AgentStatus::Active {
            self.finish_turn(
                backend.as_ref(),
                org_id,
                room_id,
                &turn,
                CommsTurnStatus::Cancelled,
                Some("Target agent is paused or disabled".to_string()),
                "turn_cancelled",
            )
            .await;
            return;
        }

        // Acquire per-host concurrency slot via HostConcurrencyScheduler.
        let host_id = effective_agent_host_id(&agent);
        let db_limit = backend
            .get_linked_host(org_id, &host_id)
            .await
            .ok()
            .flatten()
            .and_then(|h| h.max_concurrent_runs);
        let wait_notify = Arc::new(Notify::new());
        let _host_permit = match hosts
            .scheduler()
            .acquire(org_id.clone(), host_id, db_limit, wait_notify)
            .await
        {
            HostSlotAcquireOutcome::Acquired(permit) => Some(permit),
            HostSlotAcquireOutcome::Interrupted => {
                self.finish_turn(
                    backend.as_ref(),
                    org_id,
                    room_id,
                    &turn,
                    CommsTurnStatus::Interrupted,
                    Some("Interrupted while waiting for host execution slot".to_string()),
                    "turn_interrupted",
                )
                .await;
                return;
            }
        };

        let agents = backend
            .list_agents_for_org(org_id)
            .await
            .unwrap_or_default();
        let teams = backend.list_teams_for_org(org_id).await.unwrap_or_default();
        let agent_meta = backend
            .list_agent_metadata_for_org(org_id)
            .await
            .ok()
            .and_then(|mut m| m.remove(agent.id()));
        let participants = backend
            .list_comms_participants(org_id, room_id)
            .await
            .unwrap_or_default();
        let messages = backend
            .list_comms_messages(org_id, room_id)
            .await
            .unwrap_or_default();
        let last_seq_before_turn = messages.last().map(|m| m.seq).unwrap_or(0);

        let runtime_kind = agent.runtime();

        // Enforce org runtime model allowlist.
        let configured_model = agent_meta
            .as_ref()
            .and_then(|m| m.model.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if let Ok(Some(policy)) = backend
            .get_org_runtime_model_policy(org_id, runtime_kind)
            .await
            && !policy.allowed_models.is_empty()
        {
            let policy_err = match configured_model {
                None => Some(format!(
                    "Organization model policy requires an explicitly allowlisted model for {}",
                    crate::db::runtime_kind_to_str(runtime_kind)
                )),
                Some(m) if !crate::hosts::model_allowed_by_policy(m, &policy.allowed_models) => {
                    Some(format!(
                        "Model `{m}` is not permitted by the organization model policy"
                    ))
                }
                Some(_) => None,
            };
            if let Some(err_msg) = policy_err {
                self.finish_turn(
                    backend.as_ref(),
                    org_id,
                    room_id,
                    &turn,
                    CommsTurnStatus::Failed,
                    Some(err_msg),
                    "turn_failed",
                )
                .await;
                return;
            }
        }

        // Resolve live HarnessProvider (supports BOTH Local Host AND linked remote dispatch-host!).
        let (live_provider, auth_err) = match hosts
            .resolve_harness_provider_for_agent(owner, org_id, &agent)
            .await
        {
            crate::hosts::ResolvedAgentHarness::Resolved(p) => (Some(p), None),
            crate::hosts::ResolvedAgentHarness::AuthRequired(msg) => (None, Some(msg)),
            crate::hosts::ResolvedAgentHarness::LegacyFallback => (
                chat_runtime.configured_provider_for_org(org_id, runtime_kind),
                None,
            ),
        };

        if let Some(err_msg) = auth_err {
            self.finish_turn(
                backend.as_ref(),
                org_id,
                room_id,
                &turn,
                CommsTurnStatus::Failed,
                Some(err_msg),
                "turn_failed",
            )
            .await;
            return;
        }

        {
            let mut active = self.active_turns.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(ctrl) = active.get_mut(&key)
                && ctrl.turn_id == turn.id
            {
                ctrl.provider = live_provider.clone();
            }
        }

        let _ = self
            .record_and_publish_event(
                backend.as_ref(),
                org_id,
                room_id,
                Some(turn.id.clone()),
                "turn_started",
                json!({
                    "turn_id": turn.id,
                    "target_agent_id": agent.id(),
                    "target_agent_name": agent.name(),
                    "runtime_kind": runtime_kind,
                    "turn_count": room.turn_count,
                    "turn_limit": room.turn_limit,
                }),
            )
            .await;

        let Some(provider) = live_provider else {
            self.finish_turn(
                backend.as_ref(),
                org_id,
                room_id,
                &turn,
                CommsTurnStatus::Failed,
                Some("No configured runtime harness provider available for agent".to_string()),
                "turn_failed",
            )
            .await;
            return;
        };

        // Mint short-lived per-turn ephemeral worker token for dispatch-mcp (auto-revoked on drop).
        let mut token_guard: Option<EphemeralCommsTokenGuard> = None;
        let mcp_bridge = if !interrupt_flag.load(Ordering::SeqCst)
            && provider.capabilities().supports_mcp
        {
            let label = format!("comms:{}:{}", room_id.as_str(), turn.id.as_str());
            match auth
                .issue_worker_token(
                    org_id.clone(),
                    agent.id().clone(),
                    Some(label),
                    Some(EPHEMERAL_COMMS_MCP_TOKEN_TTL_SECS),
                )
                .await
            {
                Ok(issued) => {
                    let mut guard =
                        EphemeralCommsTokenGuard::new(auth.clone(), issued.record.token_id);
                    let endpoint = owner.public_url().trim_end_matches('/').to_string();
                    let mut bridge = McpBridgeConfig::new(
                        endpoint,
                        RuntimeSecret::new(issued.bearer_token.expose().to_string()),
                    );
                    let mut extra = BTreeMap::new();
                    extra.insert(
                        "DISPATCH_COMMS_ROOM_ID".to_string(),
                        room_id.as_str().to_string(),
                    );
                    extra.insert(
                        "DISPATCH_COMMS_TURN_ID".to_string(),
                        turn.id.as_str().to_string(),
                    );
                    extra.insert(
                        "DISPATCH_CHAT_AUTONOMY_MODE".to_string(),
                        ChatAutonomyMode::PlanReadOnly.as_str().to_string(),
                    );
                    if let Some(ref pid) = room.product_id {
                        extra.insert("DISPATCH_PRODUCT_ID".to_string(), pid.as_str().to_string());
                    }
                    if let Some(ref proj) = room.project_id {
                        extra.insert("DISPATCH_PROJECT_ID".to_string(), proj.as_str().to_string());
                    }
                    if let Some(ref tid) = room.ticket_id {
                        extra.insert("DISPATCH_TICKET_ID".to_string(), tid.as_str().to_string());
                    }
                    bridge.extra_env = extra;
                    if bridge.validate().is_ok() {
                        token_guard = Some(guard);
                        Some(bridge)
                    } else {
                        guard.revoke_now().await;
                        None
                    }
                }
                Err(err) => {
                    tracing::warn!(
                        org_id = %org_id,
                        room_id = %room_id,
                        error = ?err,
                        "failed to mint ephemeral comms worker token"
                    );
                    None
                }
            }
        } else {
            None
        };

        let (workspace_context, prompt, history) = build_room_turn_prompt(
            ai_service,
            &room,
            &agent,
            &participants,
            &agents,
            &teams,
            &messages,
        );

        let (ev_tx, mut ev_rx) = mpsc::channel::<ChatTurnEvent>(64);
        let partial_acc = Arc::new(StdMutex::new(String::new()));
        let tool_calls_acc: Arc<StdMutex<Vec<Value>>> = Arc::new(StdMutex::new(Vec::new()));
        let consumer_partial = Arc::clone(&partial_acc);
        let consumer_tools = Arc::clone(&tool_calls_acc);
        let consumer_engine = self.clone();
        let consumer_backend = Arc::clone(backend);
        let consumer_ai = ai_service.clone();
        let consumer_org = org_id.clone();
        let consumer_room = room_id.clone();
        let consumer_turn = turn.id.clone();
        let consumer_agent_id = agent.id().clone();

        let consumer = tokio::spawn(async move {
            while let Some(ev) = ev_rx.recv().await {
                match ev {
                    ChatTurnEvent::DeltaText { delta } => {
                        let (safe, _) = consumer_ai.redact_text(&delta);
                        {
                            let mut buf =
                                consumer_partial.lock().unwrap_or_else(|e| e.into_inner());
                            buf.push_str(&safe);
                        }
                        let _ = consumer_engine
                            .record_and_publish_event(
                                consumer_backend.as_ref(),
                                &consumer_org,
                                &consumer_room,
                                Some(consumer_turn.clone()),
                                "delta_text",
                                json!({
                                    "turn_id": consumer_turn,
                                    "target_agent_id": consumer_agent_id,
                                    "delta": safe,
                                }),
                            )
                            .await;
                    }
                    ChatTurnEvent::ToolCallStarted {
                        call_id,
                        tool_name,
                        summary,
                    } => {
                        let safe_summary = summary.map(|s| consumer_ai.redact_text(&s).0);
                        let _ = consumer_engine
                            .record_and_publish_event(
                                consumer_backend.as_ref(),
                                &consumer_org,
                                &consumer_room,
                                Some(consumer_turn.clone()),
                                "tool_call_started",
                                json!({
                                    "turn_id": consumer_turn,
                                    "target_agent_id": consumer_agent_id,
                                    "call_id": call_id,
                                    "tool_name": tool_name,
                                    "summary": safe_summary,
                                }),
                            )
                            .await;
                    }
                    ChatTurnEvent::ToolCallCompleted {
                        call_id,
                        tool_name,
                        succeeded,
                        summary,
                    } => {
                        let safe_summary = summary.map(|s| consumer_ai.redact_text(&s).0);
                        {
                            let mut list = consumer_tools.lock().unwrap_or_else(|e| e.into_inner());
                            if list.len() < 16 {
                                list.push(json!({
                                    "tool_name": tool_name,
                                    "succeeded": succeeded,
                                    "summary": safe_summary,
                                }));
                            }
                        }
                        let _ = consumer_engine
                            .record_and_publish_event(
                                consumer_backend.as_ref(),
                                &consumer_org,
                                &consumer_room,
                                Some(consumer_turn.clone()),
                                "tool_call_completed",
                                json!({
                                    "turn_id": consumer_turn,
                                    "target_agent_id": consumer_agent_id,
                                    "call_id": call_id,
                                    "tool_name": tool_name,
                                    "succeeded": succeeded,
                                    "summary": safe_summary,
                                }),
                            )
                            .await;
                    }
                    _ => {}
                }
            }
        });

        let Ok(chat_sid) = ChatSessionId::new(room_id.as_str()) else {
            return;
        };
        let Ok(chat_tid) = ChatTurnId::new(turn.id.as_str()) else {
            return;
        };

        // HARD INVARIANT: Multi-agent rooms ALWAYS run in strict `PlanReadOnly` autonomy mode.
        let provider_req = ChatProviderTurnRequest {
            org_id: org_id.clone(),
            session_id: chat_sid,
            turn_id: chat_tid,
            turn_seq: i64::from(room.turn_count.max(1)),
            agent_id: agent.id().clone(),
            agent_name: agent.name().to_string(),
            agent_role: agent.role().to_string(),
            model: agent_meta.as_ref().and_then(|m| m.model.clone()),
            profile: agent_meta.as_ref().and_then(|m| m.profile.clone()),
            prompt,
            workspace_context,
            history,
            effective_autonomy: ChatAutonomyMode::PlanReadOnly,
            working_directory: None,
            repository: None,
            base_ref: None,
            existing_handle: None,
            mcp_bridge,
            timeout: self.turn_timeout,
            approval_bridge: None,
            approval_timeout: None,
        };

        let run_result = provider.run_turn(provider_req, ev_tx).await;
        let _ = consumer.await;
        if let Some(mut guard) = token_guard {
            guard.revoke_now().await;
        }

        if interrupt_flag.load(Ordering::SeqCst) {
            let reason = interrupt_reason
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
                .unwrap_or_else(|| "Interrupted".to_string());
            self.finish_turn(
                backend.as_ref(),
                org_id,
                room_id,
                &turn,
                CommsTurnStatus::Interrupted,
                Some(reason),
                "turn_interrupted",
            )
            .await;
            return;
        }

        match run_result {
            Ok(output) => {
                if output.interrupted {
                    self.finish_turn(
                        backend.as_ref(),
                        org_id,
                        room_id,
                        &turn,
                        CommsTurnStatus::Interrupted,
                        Some("Turn interrupted".to_string()),
                        "turn_interrupted",
                    )
                    .await;
                    return;
                }

                // Check if the agent already posted via `post_room_message` during the turn to
                // avoid persisting a duplicate message.
                let latest_messages = backend
                    .list_comms_messages(org_id, room_id)
                    .await
                    .unwrap_or_default();
                let already_posted = latest_messages.iter().any(|m| {
                    m.seq > last_seq_before_turn
                        && m.sender_kind == CommsMessageSenderKind::Agent
                        && m.sender_agent_id.as_ref() == Some(agent.id())
                });

                if !already_posted {
                    let buffered = partial_acc
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .clone();
                    let raw_text = output
                        .final_text
                        .filter(|s| !s.trim().is_empty())
                        .unwrap_or(buffered);
                    let trimmed = raw_text.trim();
                    if !trimmed.is_empty()
                        && backend
                            .get_comms_room(org_id, room_id)
                            .await
                            .ok()
                            .flatten()
                            .is_some_and(|r| r.status == CommsRoomStatus::Active)
                    {
                        let (safe_text, _) = ai_service.redact_text(trimmed);
                        let bounded =
                            truncate_utf8(&safe_text, dispatch_core::MAX_COMMS_MESSAGE_CONTENT_LEN);
                        let tools_vec = tool_calls_acc
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .clone();
                        let tool_summary_json = if tools_vec.is_empty() {
                            None
                        } else {
                            Some(json!({ "tools": tools_vec }))
                        };
                        if let Ok(msg_id) = generate_hex_id("rmsg_")
                            .and_then(|s| RoomMessageId::new(s).map_err(|_| OwnerError::Internal))
                            && let Ok((_, persisted_msg)) = backend
                                .append_comms_message(&AppendCommsMessageInput {
                                    id: msg_id,
                                    org_id: org_id.clone(),
                                    room_id: room_id.clone(),
                                    sender_kind: CommsMessageSenderKind::Agent,
                                    sender_agent_id: Some(agent.id().clone()),
                                    content: bounded,
                                    mentioned_agent_ids: Vec::new(),
                                    model: output.model.clone(),
                                    tool_summary_json,
                                    resume_from_owner_input: false,
                                })
                                .await
                        {
                            let msg_item = format_message_item(&persisted_msg, &agents);
                            let _ = self
                                .record_and_publish_event(
                                    backend.as_ref(),
                                    org_id,
                                    room_id,
                                    Some(turn.id.clone()),
                                    "message_posted",
                                    json!({ "message": msg_item }),
                                )
                                .await;
                        }
                    }
                }

                self.finish_turn(
                    backend.as_ref(),
                    org_id,
                    room_id,
                    &turn,
                    CommsTurnStatus::Completed,
                    None,
                    "turn_completed",
                )
                .await;
            }
            Err(err) => {
                let (safe_err, _) = ai_service.redact_text(&err.to_string());
                let bounded_err = truncate_utf8(&safe_err, 512);
                self.finish_turn(
                    backend.as_ref(),
                    org_id,
                    room_id,
                    &turn,
                    CommsTurnStatus::Failed,
                    Some(bounded_err),
                    "turn_failed",
                )
                .await;
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn finish_turn(
        &self,
        backend: &dyn OwnerBackend,
        org_id: &OrgId,
        room_id: &RoomId,
        turn: &CommsTurnRecord,
        status: CommsTurnStatus,
        error_message: Option<String>,
        event_type: &str,
    ) {
        let _ = backend
            .complete_comms_turn(&CompleteCommsTurnInput {
                org_id: org_id.clone(),
                room_id: room_id.clone(),
                turn_id: turn.id.clone(),
                status,
                error_message: error_message.clone(),
            })
            .await;
        let _ = self
            .record_and_publish_event(
                backend,
                org_id,
                room_id,
                Some(turn.id.clone()),
                event_type,
                json!({
                    "turn_id": turn.id,
                    "target_agent_id": turn.target_agent_id,
                    "status": status,
                    "error_message": error_message,
                }),
            )
            .await;
    }

    async fn record_and_publish_event(
        &self,
        backend: &dyn OwnerBackend,
        org_id: &OrgId,
        room_id: &RoomId,
        turn_id: Option<RoomTurnId>,
        event_type: &str,
        payload_json: Value,
    ) -> Result<CommsEventRecord, OwnerError> {
        let rec = backend
            .append_comms_event(&AppendCommsEventInput {
                org_id: org_id.clone(),
                room_id: room_id.clone(),
                turn_id,
                event_type: event_type.to_string(),
                payload_json,
            })
            .await?;
        self.publish_event(CommsStreamEvent {
            org_id: rec.org_id.clone(),
            room_id: rec.room_id.clone(),
            seq: Some(rec.seq),
            turn_id: rec.turn_id.clone(),
            event_type: rec.event_type.clone(),
            payload_json: rec.payload_json.clone(),
            created_at: rec.created_at,
        });
        Ok(rec)
    }

    // -----------------------------------------------------------------------
    // Read / Projection Helpers
    // -----------------------------------------------------------------------

    async fn load_room_detail(
        &self,
        backend: &dyn OwnerBackend,
        org_id: &OrgId,
        room_id: &RoomId,
    ) -> Result<CommsRoomDetailResponse, OwnerError> {
        let Some(room) = backend.get_comms_room(org_id, room_id).await? else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        let agents = backend.list_agents_for_org(org_id).await?;
        let teams = backend.list_teams_for_org(org_id).await?;
        let participants_raw = backend.list_comms_participants(org_id, room_id).await?;
        let messages_raw = backend.list_comms_messages(org_id, room_id).await?;
        let turns_raw = backend.list_comms_turns(org_id, room_id).await?;
        let events_raw = backend.list_comms_events(org_id, room_id, 0).await?;

        let active_turn_count = turns_raw.iter().filter(|t| t.status.is_active()).count() as u64;
        let latest = messages_raw.last();
        let summary = assemble_room_summary(
            &room,
            &participants_raw,
            &agents,
            &teams,
            latest,
            messages_raw.len() as u64,
            active_turn_count,
        );

        let participants = participants_raw
            .iter()
            .map(|p| format_participant_item(p, &agents, &teams))
            .collect();
        let messages = messages_raw
            .iter()
            .map(|m| format_message_item(m, &agents))
            .collect();
        let turns = turns_raw
            .iter()
            .map(|t| format_turn_item(t, &agents))
            .collect();
        let events = events_raw
            .into_iter()
            .map(|e| CommsEventItem {
                org_id: e.org_id,
                room_id: e.room_id,
                seq: e.seq,
                turn_id: e.turn_id,
                event_type: e.event_type,
                payload_json: e.payload_json,
                created_at: e.created_at,
            })
            .collect();

        Ok(CommsRoomDetailResponse {
            room: summary,
            participants,
            messages,
            turns,
            events,
        })
    }

    async fn build_single_room_summary(
        &self,
        backend: &dyn OwnerBackend,
        org_id: &OrgId,
        room: &CommsRoomRecord,
    ) -> Result<CommsRoomSummary, OwnerError> {
        let agents = backend.list_agents_for_org(org_id).await?;
        let teams = backend.list_teams_for_org(org_id).await?;
        let participants = backend.list_comms_participants(org_id, &room.id).await?;
        let messages = backend.list_comms_messages(org_id, &room.id).await?;
        let turns = backend.list_comms_turns(org_id, &room.id).await?;
        let active_turn_count = turns.iter().filter(|t| t.status.is_active()).count() as u64;
        Ok(assemble_room_summary(
            room,
            &participants,
            &agents,
            &teams,
            messages.last(),
            messages.len() as u64,
            active_turn_count,
        ))
    }

    pub async fn build_room_summaries(
        &self,
        backend: &dyn OwnerBackend,
        org_id: &OrgId,
        rooms: &[CommsRoomRecord],
    ) -> Result<Vec<CommsRoomSummary>, OwnerError> {
        if rooms.is_empty() {
            return Ok(Vec::new());
        }
        let agents = backend.list_agents_for_org(org_id).await?;
        let teams = backend.list_teams_for_org(org_id).await?;
        let all_participants = backend.list_comms_participants_for_org(org_id).await?;
        let latest_by_room = backend.list_latest_comms_messages_for_org(org_id).await?;
        let active_turns = backend.list_active_comms_turns().await?;

        let mut participants_by_room: HashMap<&RoomId, Vec<&CommsParticipantRecord>> =
            HashMap::new();
        for p in &all_participants {
            participants_by_room.entry(&p.room_id).or_default().push(p);
        }
        let mut active_turns_by_room: HashMap<&RoomId, u64> = HashMap::new();
        for t in &active_turns {
            if &t.org_id == org_id && t.status.is_active() {
                *active_turns_by_room.entry(&t.room_id).or_default() += 1;
            }
        }

        let mut out = Vec::with_capacity(rooms.len());
        for room in rooms {
            let parts: Vec<CommsParticipantRecord> = participants_by_room
                .get(&room.id)
                .map(|v| v.iter().copied().cloned().collect())
                .unwrap_or_default();
            let (latest_msg, msg_count) = match latest_by_room.get(&room.id) {
                Some((m, count)) => (Some(m), *count),
                None => (None, 0),
            };
            let active_count = active_turns_by_room.get(&room.id).copied().unwrap_or(0);
            out.push(assemble_room_summary(
                room,
                &parts,
                &agents,
                &teams,
                latest_msg,
                msg_count,
                active_count,
            ));
        }
        Ok(out)
    }
}

// ---------------------------------------------------------------------------
// Formatting, Prompt Construction & Roster Helpers
// ---------------------------------------------------------------------------

fn build_room_turn_prompt(
    ai_service: &WorkspaceAiService,
    room: &CommsRoomRecord,
    target_agent: &Agent,
    participants: &[CommsParticipantRecord],
    agents: &[Agent],
    teams: &[Team],
    messages: &[CommsMessageRecord],
) -> (String, String, Vec<(String, String)>) {
    let team_by_id: HashMap<&TeamId, &Team> = teams.iter().map(|t| (t.id(), t)).collect();
    let agent_by_id: HashMap<&AgentId, &Agent> = agents.iter().map(|a| (a.id(), a)).collect();

    let mut ctx = Vec::new();
    ctx.push(format!(
        "MULTI-AGENT ROOM: '{}' (room_id={}, kind={}, turn={}/{})",
        room.title,
        room.id,
        room.kind.as_str(),
        room.turn_count,
        room.turn_limit
    ));
    if !room.topic.is_empty() {
        let (safe_topic, _) = ai_service.redact_text(&room.topic);
        ctx.push(format!("Room Topic: {safe_topic}"));
    }
    ctx.push(format!(
        "You are: {} (agent_id={}, role='{}')",
        target_agent.name(),
        target_agent.id(),
        target_agent.role()
    ));

    ctx.push("Room Participants:".to_string());
    for p in participants {
        if let Some(a) = agent_by_id.get(&p.agent_id) {
            let team_label = team_by_id
                .get(a.team_id())
                .map(|t| {
                    if t.lead_agent_id() == Some(a.id()) {
                        format!("{} [Team Lead]", t.name())
                    } else {
                        t.name().to_string()
                    }
                })
                .unwrap_or_else(|| a.team_id().as_str().to_string());
            ctx.push(format!(
                "- {} (agent_id={}, role='{}', team='{}')",
                a.name(),
                a.id(),
                a.role(),
                team_label
            ));
        }
    }

    ctx.push(
        "ROOM RULES (STRICT): \
         1. Agent-to-agent rooms are strictly READ-ONLY discussion, inspection, and ticket-coordination. \
         NEVER mutate code, files, branches, or infrastructure directly from a room; file or update tracked tickets if implementation work is needed. \
         2. To respond and hand off to another participant, call `post_room_message` with `room_id` and `mentioned_agent_ids` (at most 2 participants). \
         OMIT `mentioned_agent_ids` when wrapping up or answering without needing another reply so the room does not loop. \
         3. If blocked on a human decision, call `escalate_to_owner` with a clear reason and question. \
         4. If you are a Team Lead or Executive and need a specialist from your own team or reporting subtree, you may call `invite_to_room`."
            .to_string(),
    );

    let recent: Vec<&CommsMessageRecord> = messages
        .iter()
        .rev()
        .take(MAX_ROOM_HISTORY_MESSAGES)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();

    let mut history = Vec::with_capacity(recent.len());
    let mut transcript_lines = Vec::with_capacity(recent.len());
    for m in &recent {
        let sender_label = match m.sender_kind {
            CommsMessageSenderKind::Owner => "Owner".to_string(),
            CommsMessageSenderKind::System => "System".to_string(),
            CommsMessageSenderKind::Agent => m
                .sender_agent_id
                .as_ref()
                .and_then(|aid| agent_by_id.get(aid))
                .map(|a| format!("{} ({})", a.name(), a.id()))
                .or_else(|| m.sender_agent_id.as_ref().map(|id| id.as_str().to_string()))
                .unwrap_or_else(|| "Agent".to_string()),
        };
        let (safe_body, _) = ai_service.redact_text(&m.content);
        let bounded = truncate_utf8(&safe_body, MAX_ROOM_HISTORY_MSG_BYTES);
        let mentions_suffix = if m.mentioned_agent_ids.is_empty() {
            String::new()
        } else {
            let list: Vec<&str> = m.mentioned_agent_ids.iter().map(AgentId::as_str).collect();
            format!(" [mentions: {}]", list.join(", "))
        };
        transcript_lines.push(format!(
            "[#{}] {}{}: {}",
            m.seq, sender_label, mentions_suffix, bounded
        ));
        history.push((sender_label, bounded));
    }

    let prompt = format!(
        "You were @mentioned in multi-agent room '{}' (room_id={}).\n\nRecent transcript:\n{}\n\n\
         Respond concisely to the latest message. Use `post_room_message` with `mentioned_agent_ids` ONLY if another participant needs to reply; otherwise answer directly or omit `mentioned_agent_ids` so the conversation settles cleanly.",
        room.title,
        room.id,
        transcript_lines.join("\n")
    );

    (ctx.join("\n"), prompt, history)
}

pub(crate) async fn load_org_roster_snapshot(
    backend: &dyn OwnerBackend,
    org_id: &OrgId,
) -> Result<(OrgRoster, Vec<Team>, Vec<Agent>), OwnerError> {
    let org = backend
        .get_organization(org_id)
        .await?
        .ok_or(OwnerError::NotFound("organization not found"))?;
    let teams = backend.list_teams_for_org(org_id).await?;
    let agents = backend.list_agents_for_org(org_id).await?;
    let roster = build_org_roster_from_parts(&org, &teams, &agents)?;
    Ok((roster, teams, agents))
}

pub(crate) fn build_org_roster_from_parts(
    org: &Organization,
    teams: &[Team],
    agents: &[Agent],
) -> Result<OrgRoster, OwnerError> {
    let mut roster = OrgRoster::new();
    roster
        .register_organization(org.clone())
        .map_err(|_| OwnerError::Internal)?;

    let mut pending_leads = Vec::new();
    for team in teams {
        let base = Team::new(
            team.id().clone(),
            team.org_id().clone(),
            team.name(),
            team.key(),
        )
        .map_err(|_| OwnerError::Internal)?;
        roster
            .register_team(base)
            .map_err(|_| OwnerError::Internal)?;
        if let Some(lead) = team.lead_agent_id() {
            pending_leads.push((team.id().clone(), lead.clone()));
        }
    }

    let mut pending_managers = Vec::new();
    for agent in agents {
        let base = match agent.host_id() {
            Some(h) => Agent::new_with_host(
                agent.id().clone(),
                agent.org_id().clone(),
                agent.team_id().clone(),
                agent.name(),
                agent.role(),
                agent.runtime(),
                h.clone(),
            ),
            None => Agent::new(
                agent.id().clone(),
                agent.org_id().clone(),
                agent.team_id().clone(),
                agent.name(),
                agent.role(),
                agent.runtime(),
            ),
        }
        .map_err(|_| OwnerError::Internal)?
        .with_credentials(agent.credential_grants().iter().cloned())
        .with_permissions(agent.execution_permissions().iter().copied())
        .with_status(agent.status())
        .with_chat_autonomy_mode(agent.chat_autonomy_mode());
        roster
            .register_agent(base)
            .map_err(|_| OwnerError::Internal)?;
        if let Some(mgr) = agent.reports_to() {
            pending_managers.push((agent.id().clone(), mgr.clone()));
        }
    }
    for (aid, mgr) in pending_managers {
        roster
            .set_manager(&aid, Some(mgr))
            .map_err(|_| OwnerError::Internal)?;
    }
    for (tid, lead) in pending_leads {
        roster
            .set_team_lead_hydrated(&tid, Some(lead))
            .map_err(|_| OwnerError::Internal)?;
    }
    Ok(roster)
}

fn assemble_room_summary(
    room: &CommsRoomRecord,
    participants: &[CommsParticipantRecord],
    agents: &[Agent],
    teams: &[Team],
    latest_message: Option<&CommsMessageRecord>,
    message_count: u64,
    active_turn_count: u64,
) -> CommsRoomSummary {
    let agent_by_id: HashMap<&AgentId, &Agent> = agents.iter().map(|a| (a.id(), a)).collect();
    let team_by_id: HashMap<&TeamId, &Team> = teams.iter().map(|t| (t.id(), t)).collect();

    let participant_summaries = participants
        .iter()
        .filter_map(|p| {
            let a = agent_by_id.get(&p.agent_id)?;
            let team = team_by_id.get(a.team_id());
            let team_name = team
                .map(|t| t.name().to_string())
                .unwrap_or_else(|| a.team_id().as_str().to_string());
            let is_team_lead = team.is_some_and(|t| t.lead_agent_id() == Some(a.id()));
            Some(CommsParticipantSummary {
                agent_id: a.id().clone(),
                agent_name: a.name().to_string(),
                agent_role: a.role().to_string(),
                team_id: a.team_id().clone(),
                team_name,
                is_team_lead,
                status: a.status().into(),
            })
        })
        .collect();

    let (latest_preview, latest_sender, latest_at) = match latest_message {
        Some(m) => {
            let sender = match m.sender_kind {
                CommsMessageSenderKind::Owner => Some("Owner".to_string()),
                CommsMessageSenderKind::System => Some("System".to_string()),
                CommsMessageSenderKind::Agent => m
                    .sender_agent_id
                    .as_ref()
                    .and_then(|aid| agent_by_id.get(aid))
                    .map(|a| a.name().to_string())
                    .or_else(|| m.sender_agent_id.as_ref().map(|id| id.as_str().to_string())),
            };
            (
                format_chat_message_preview(&m.content),
                sender,
                Some(m.created_at),
            )
        }
        None => (None, None, None),
    };

    CommsRoomSummary {
        id: room.id.clone(),
        org_id: room.org_id.clone(),
        title: room.title.clone(),
        topic: room.topic.clone(),
        kind: room.kind,
        status: room.status,
        pause_reason: room.pause_reason.clone(),
        created_by_agent_id: room.created_by_agent_id.clone(),
        created_by_owner: room.created_by_owner,
        parent_chat_session_id: room.parent_chat_session_id.clone(),
        product_id: room.product_id.clone(),
        project_id: room.project_id.clone(),
        ticket_id: room.ticket_id.clone(),
        turn_count: room.turn_count,
        turn_limit: room.turn_limit,
        escalation_card_id: room.escalation_card_id.clone(),
        participants: participant_summaries,
        latest_message_preview: latest_preview,
        latest_message_sender: latest_sender,
        latest_message_at: latest_at,
        message_count,
        active_turn_count,
        created_at: room.created_at,
        updated_at: room.updated_at,
        closed_at: room.closed_at,
    }
}

fn format_participant_item(
    p: &CommsParticipantRecord,
    agents: &[Agent],
    teams: &[Team],
) -> CommsParticipantItem {
    let agent = agents.iter().find(|a| a.id() == &p.agent_id);
    let team = agent.and_then(|a| teams.iter().find(|t| t.id() == a.team_id()));
    let invited_by_name = p.invited_by_agent_id.as_ref().and_then(|inv_id| {
        agents
            .iter()
            .find(|a| a.id() == inv_id)
            .map(|a| a.name().to_string())
    });
    let team_id = agent
        .map(|a| a.team_id().clone())
        .unwrap_or_else(|| TeamId::new("team_unknown").expect("static id"));
    CommsParticipantItem {
        room_id: p.room_id.clone(),
        agent_id: p.agent_id.clone(),
        agent_name: agent
            .map(|a| a.name().to_string())
            .unwrap_or_else(|| p.agent_id.as_str().to_string()),
        agent_role: agent
            .map(|a| a.role().to_string())
            .unwrap_or_else(|| "agent".to_string()),
        team_id: team_id.clone(),
        team_name: team
            .map(|t| t.name().to_string())
            .unwrap_or_else(|| team_id.as_str().to_string()),
        is_team_lead: team.is_some_and(|t| t.lead_agent_id() == Some(&p.agent_id)),
        status: agent
            .map(|a| a.status().into())
            .unwrap_or(super::types::OwnerAgentStatus::Disabled),
        invited_by_agent_id: p.invited_by_agent_id.clone(),
        invited_by_agent_name: invited_by_name,
        invited_by_owner: p.invited_by_owner,
        joined_at: p.joined_at,
    }
}

fn format_message_item(m: &CommsMessageRecord, agents: &[Agent]) -> CommsMessageItem {
    let sender_name = match m.sender_kind {
        CommsMessageSenderKind::Owner => Some("Owner".to_string()),
        CommsMessageSenderKind::System => Some("System".to_string()),
        CommsMessageSenderKind::Agent => m.sender_agent_id.as_ref().map(|aid| {
            agents
                .iter()
                .find(|a| a.id() == aid)
                .map(|a| a.name().to_string())
                .unwrap_or_else(|| aid.as_str().to_string())
        }),
    };
    CommsMessageItem {
        id: m.id.clone(),
        room_id: m.room_id.clone(),
        seq: m.seq,
        sender_kind: m.sender_kind,
        sender_agent_id: m.sender_agent_id.clone(),
        sender_name,
        content: m.content.clone(),
        mentioned_agent_ids: m.mentioned_agent_ids.clone(),
        model: m.model.clone(),
        tool_summary_json: m.tool_summary_json.clone(),
        created_at: m.created_at,
    }
}

fn format_turn_item(t: &CommsTurnRecord, agents: &[Agent]) -> CommsTurnItem {
    let target_name = agents
        .iter()
        .find(|a| a.id() == &t.target_agent_id)
        .map(|a| a.name().to_string())
        .unwrap_or_else(|| t.target_agent_id.as_str().to_string());
    CommsTurnItem {
        id: t.id.clone(),
        room_id: t.room_id.clone(),
        target_agent_id: t.target_agent_id.clone(),
        target_agent_name: target_name,
        triggered_by_message_id: t.triggered_by_message_id.clone(),
        status: t.status,
        error_message: t.error_message.clone(),
        created_at: t.created_at,
        started_at: t.started_at,
        completed_at: t.completed_at,
    }
}

fn map_comms_err(err: CommsError) -> OwnerError {
    match err {
        CommsError::EmptyField { .. } => OwnerError::BadRequest("required room field is empty"),
        CommsError::TooLong { .. } => OwnerError::BadRequest("room field exceeds maximum length"),
        CommsError::InvalidCharacters { .. } => {
            OwnerError::BadRequest("room field contains invalid control characters")
        }
        CommsError::TooManyMentions { .. } => {
            OwnerError::BadRequest("a room message may mention at most 2 agents")
        }
        CommsError::InvalidTurnLimit { .. } => {
            OwnerError::BadRequest("room turn_limit must be between 1 and 200")
        }
        _ => OwnerError::BadRequest("invalid agent comms room parameter"),
    }
}

fn map_comms_roster_err(err: RosterError) -> OwnerError {
    match err {
        RosterError::EmptyRoomParticipants => {
            OwnerError::BadRequest("room must include at least one other active participant")
        }
        RosterError::AgentNotFound(_) => OwnerError::NotFound("agent not found in organization"),
        RosterError::AgentNotActive { .. } => {
            OwnerError::Forbidden("agent is not active in the organization roster")
        }
        RosterError::CrossOrgCommunication { .. } => {
            OwnerError::Forbidden("cross-organization communication is forbidden")
        }
        RosterError::UnauthorizedRoomParticipant { .. } => OwnerError::Forbidden(
            "participant is not reachable under the organization communication topology",
        ),
        RosterError::CrossTeamRoomUnauthorized { .. } => {
            OwnerError::Forbidden("only a team lead or executive may open a cross-team room")
        }
        RosterError::NotRoomParticipant { .. } => {
            OwnerError::Forbidden("agent is not a participant in this room")
        }
        RosterError::InviteUnauthorized { .. } => {
            OwnerError::Forbidden("only a team lead or executive may invite participants to a room")
        }
        RosterError::AlreadyRoomParticipant { .. } => {
            OwnerError::Conflict("agent is already a participant in this room")
        }
        RosterError::InviteeOutOfSubtree { .. } => OwnerError::Forbidden(
            "inviter may only invite active agents from their own team or reporting subtree",
        ),
        _ => OwnerError::Forbidden("communication topology authorization failed"),
    }
}

fn generate_hex_id(prefix: &str) -> Result<String, OwnerError> {
    let mut bytes = [0u8; 12];
    OsRng
        .try_fill_bytes(&mut bytes)
        .map_err(|_| OwnerError::Internal)?;
    let mut out = String::with_capacity(prefix.len() + 24);
    out.push_str(prefix);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02x}");
    }
    Ok(out)
}

fn truncate_utf8(input: &str, max_bytes: usize) -> String {
    if input.len() <= max_bytes {
        return input.to_string();
    }
    let mut end = max_bytes;
    while end > 0 && !input.is_char_boundary(end) {
        end -= 1;
    }
    input[..end].to_string()
}
