//! Live PostgreSQL 16 integration tests for migrations, core repositories,
//! PostgreSQL-backed auth stores, active-execution partial unique indexes,
//! cross-organization isolation, and startup `ExecutionLocks::from_persisted` recovery.
//!
//! Offline runs (`cargo test --workspace --locked`) skip cleanly when `TEST_DATABASE_URL`
//! is unset. CI sets both `TEST_DATABASE_URL` and `REQUIRE_POSTGRES_TESTS=1` so a missing
//! or unreachable database fails loudly.

use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, to_bytes};
use axum::http::{Method, Request, StatusCode, header};
use chrono::{Duration as ChronoDuration, Utc};
use dispatch_core::{
    ActionType, Agent, AgentId, AgentStatus, CredentialId, DecisionCard, DecisionCardId,
    DecisionCardKind, EnvironmentTier, ExecutionGuardrails, ExecutionId, ExecutionLocks,
    ExecutionOutcome, ExecutionRecord, GitCommitSha, HostId, OrgId, Organization, PolicyScope,
    Product, ProductId, ProductPolicy, ProductStatus, ProjectGuardrails, ProjectId, ProjectScope,
    ProjectUsage, PullRequestRef, RepoIdentifier, ReviewGate, ReviewGateDecision, ReviewId,
    ReviewPolicy, ReviewRecord, ReviewVerdict, RuntimeKind, ServerConfig, Sha256Digest,
    StopControl, StopScope, SubtaskScope, TargetEnvironment, Team, TeamId, TerminalOutcome,
    TicketId, TicketKind, TicketStage, TicketWorkflow, default_product_name_from_id,
    slugify_product_name,
};
use dispatch_server::auth::crypto::{NATIVE_OWNER_TOKEN_PREFIX, hash_native_owner_token};
use dispatch_server::auth::{
    AuthError, AuthPolicy, AuthService, AuthStoreError, OwnerSession, SessionKind, SessionStore,
    WorkerTokenRecord, WorkerTokenStore,
};
use dispatch_server::db::{
    ArtifactReference, DbError, LinearTeamStatusMapping, PendingQuestionRecord,
    PendingQuestionStatus, ProjectRecord, ProjectStatus, Repositories, RoutineRecord, TicketRecord,
    run_migrations,
};
use dispatch_server::{AppState, build_router};
use serde_json::{Value, json};
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use tower::ServiceExt;

fn test_database_url() -> Option<String> {
    match std::env::var("TEST_DATABASE_URL") {
        Ok(url) if !url.trim().is_empty() => Some(url.trim().to_string()),
        _ => {
            if std::env::var("REQUIRE_POSTGRES_TESTS").as_deref() == Ok("1") {
                panic!(
                    "REQUIRE_POSTGRES_TESTS=1 is set, but TEST_DATABASE_URL is missing or empty"
                );
            }
            None
        }
    }
}

struct TestDb {
    admin_pool: PgPool,
    pool: PgPool,
    schema: String,
}

impl TestDb {
    async fn setup() -> Option<Self> {
        let url = test_database_url()?;
        let schema = format!("dispatch_test_{:016x}", rand::random::<u64>());

        let admin_pool = PgPoolOptions::new()
            .max_connections(2)
            .acquire_timeout(Duration::from_secs(10))
            .connect(&url)
            .await
            .expect("connect admin pool to TEST_DATABASE_URL");

        sqlx::query(&format!(r#"CREATE SCHEMA "{schema}""#))
            .execute(&admin_pool)
            .await
            .expect("create isolated test schema");

        let schema_for_hook = schema.clone();
        let pool = PgPoolOptions::new()
            .max_connections(6)
            .acquire_timeout(Duration::from_secs(10))
            .after_connect(move |conn, _meta| {
                let stmt = format!(r#"SET search_path TO "{schema_for_hook}""#);
                Box::pin(async move {
                    sqlx::query(&stmt).execute(conn).await?;
                    Ok(())
                })
            })
            .connect(&url)
            .await
            .expect("connect schema-scoped pool");

        run_migrations(&pool)
            .await
            .expect("initial migrations must succeed on fresh schema");

        Some(Self {
            admin_pool,
            pool,
            schema,
        })
    }

    fn repos(&self) -> Repositories {
        Repositories::new(self.pool.clone())
    }

    async fn cleanup(self) {
        self.pool.close().await;
        let _ = sqlx::query(&format!(
            r#"DROP SCHEMA IF EXISTS "{}" CASCADE"#,
            self.schema
        ))
        .execute(&self.admin_pool)
        .await;
        self.admin_pool.close().await;
    }
}

fn sha_fill(hex_char: char) -> GitCommitSha {
    GitCommitSha::parse(hex_char.to_string().repeat(40)).expect("valid git sha")
}

fn sha256_fill(hex_char: char) -> Sha256Digest {
    Sha256Digest::parse(hex_char.to_string().repeat(64)).expect("valid sha256")
}

fn sample_product(org_id: &OrgId, product_id: &ProductId) -> Product {
    let name = default_product_name_from_id(product_id);
    let slug = slugify_product_name(&name);
    Product::new(
        product_id.clone(),
        org_id.clone(),
        name,
        slug,
        "",
        ProductStatus::Active,
    )
    .expect("valid sample product")
}

fn sample_product_policy(org_id: &OrgId, product_id: &ProductId) -> ProductPolicy {
    let scope = PolicyScope::new(
        [
            RepoIdentifier::parse("example-org/dispatch").unwrap(),
            RepoIdentifier::parse("example-org/infra").unwrap(),
        ],
        [
            TargetEnvironment::new("dev-sandbox", EnvironmentTier::Development).unwrap(),
            TargetEnvironment::new("staging-eu", EnvironmentTier::Staging).unwrap(),
            TargetEnvironment::new("prod-primary", EnvironmentTier::Production).unwrap(),
        ],
        [
            ActionType::ReadRepo,
            ActionType::CreateBranch,
            ActionType::PushCode,
            ActionType::OpenPullRequest,
            ActionType::RunTests,
            ActionType::DeployStaging,
            ActionType::DeployProduction,
            ActionType::ModifyInfrastructure,
        ],
    )
    .unwrap();
    ProductPolicy {
        org_id: org_id.clone(),
        product_id: product_id.clone(),
        scope,
        execution_guardrails: ExecutionGuardrails::new(300, 1_800, 3_600).unwrap(),
        project_guardrails: ProjectGuardrails::new(7_200, 10, 4).unwrap(),
    }
}

#[tokio::test]
async fn migrations_are_idempotent_on_fresh_database() {
    let Some(db) = TestDb::setup().await else {
        return;
    };

    // Running migrations a second time against the same schema must succeed cleanly.
    run_migrations(&db.pool)
        .await
        .expect("re-running migrations must be idempotent");

    db.cleanup().await;
}

mod turn_leases {
    use super::*;
    use dispatch_core::{ChatSessionId, ChatTurnStatus, CommsTurnStatus, RoomId};
    use dispatch_server::owner::backend::{
        AgentChatTurnRecord, ChatLeaseRenewal, ClaimNextCommsTurnResult, CommsTurnRecord,
        CompleteChatTurnInput, CompleteCommsTurnInput,
    };
    use dispatch_server::owner::{OwnerBackend, OwnerError, PostgresOwnerBackend};

    struct Claims {
        backend: PostgresOwnerBackend,
        chat: AgentChatTurnRecord,
        comms: CommsTurnRecord,
    }

    async fn claim_both(db: &TestDb) -> Claims {
        // Omit the new columns to exercise migration 0019's defaults for existing queues.
        sqlx::raw_sql(r#"
            INSERT INTO organizations (id, name, slug) VALUES ('org', 'Org', 'org');
            INSERT INTO teams (id, org_id, name, team_key) VALUES ('team', 'org', 'Team', 'TM');
            INSERT INTO agents (id, org_id, team_id, name, role, runtime_kind)
                VALUES ('agent', 'org', 'team', 'Agent', 'Engineer', 'codex');
            INSERT INTO agent_chat_sessions (id, org_id, agent_id, scope_kind, title)
                VALUES ('chat', 'org', 'agent', 'workspace', 'Chat');
            INSERT INTO agent_chat_turns (id, org_id, session_id, turn_seq, mode, status)
                VALUES ('send', 'org', 'chat', 1, 'send', 'queued');
            INSERT INTO agent_comms_rooms (id, org_id, title, kind)
                VALUES ('room', 'org', 'Room', 'intra_team');
            INSERT INTO agent_comms_participants (org_id, room_id, agent_id)
                VALUES ('org', 'room', 'agent');
            INSERT INTO agent_comms_messages (id, org_id, room_id, seq, sender_kind, content)
                VALUES ('msg', 'org', 'room', 1, 'owner', 'Hello');
            INSERT INTO agent_comms_turns (id, org_id, room_id, target_agent_id, triggered_by_message_id)
                VALUES ('turn', 'org', 'room', 'agent', 'msg');
        "#).execute(&db.pool).await.unwrap();
        let org = OrgId::new("org").unwrap();
        let session = ChatSessionId::new("chat").unwrap();
        let room = RoomId::new("room").unwrap();
        let backend = PostgresOwnerBackend::new(db.repos());
        let chat = backend
            .claim_next_queued_chat_turn(&org, &session)
            .await
            .unwrap()
            .claimed
            .unwrap();
        assert_eq!(chat.claim_generation, 1);
        let ClaimNextCommsTurnResult::Claimed { turn: comms, .. } = backend
            .claim_next_queued_comms_turn_with_lease(&org, &room, Some(ChronoDuration::seconds(60)))
            .await
            .unwrap()
        else {
            panic!("expected comms claim")
        };
        Claims {
            backend,
            chat,
            comms,
        }
    }

    async fn disconnect_owner(db: &TestDb, key: i64) {
        // Target only this test backend's dedicated session, even under parallel tests.
        let terminated: bool = sqlx::query_scalar(
            "SELECT pg_terminate_backend(pid, 5000) FROM pg_locks
             WHERE locktype = 'advisory' AND mode = 'ExclusiveLock' AND granted
               AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
               AND objsubid = 1 AND ((classid::bigint << 32) | objid::bigint) = $1",
        )
        .bind(key)
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert!(terminated);
    }

    #[tokio::test]
    async fn peer_stop_recovers_expired_or_disconnected_claim_with_original_reason() {
        use dispatch_server::owner::{
            ChatRuntimeEngine, InterruptChatTurnRequest, OwnerService, WorkspaceAiService,
        };

        for expired in [true, false] {
            let Some(db) = TestDb::setup().await else {
                return;
            };
            let Claims { backend, chat, .. } = claim_both(&db).await;
            let peer = Arc::new(PostgresOwnerBackend::new(db.repos()));
            let owner = OwnerService::new(
                peer.clone(),
                Arc::new(ServerConfig::from_map(&Default::default()).unwrap()),
            );
            let engine = ChatRuntimeEngine::from_env_map(&Default::default());
            let ai = WorkspaceAiService::unconfigured();
            let stop = async |reason: &str| {
                engine
                    .interrupt_turn(
                        &owner,
                        &ai,
                        Some(chat.org_id.as_str()),
                        &chat.session_id,
                        &chat.id,
                        InterruptChatTurnRequest {
                            reason: Some(reason.into()),
                        },
                    )
                    .await
                    .unwrap()
            };
            if expired {
                sqlx::query("UPDATE agent_chat_turns SET leased_until = clock_timestamp() - interval '1 second'")
                    .execute(&db.pool).await.unwrap();
            } else {
                assert_eq!(
                    stop("original reason").await.turn.status,
                    ChatTurnStatus::Running
                );
                assert_eq!(
                    backend.renew_chat_turn_lease(&chat).await.unwrap(),
                    ChatLeaseRenewal::InterruptRequested("original reason".into())
                );
                let key = sqlx::query_scalar("SELECT lease_owner FROM agent_chat_turns")
                    .fetch_one(&db.pool)
                    .await
                    .unwrap();
                disconnect_owner(&db, key).await;
            }
            let response = stop("stop orphan").await;
            assert!(response.interrupt_requested);
            assert_eq!(response.turn.status, ChatTurnStatus::Interrupted);
            let expected = if expired {
                "stop orphan"
            } else {
                "original reason"
            };
            assert_eq!(response.turn.error_summary.as_deref(), Some(expected));
            let events = peer
                .list_chat_events_since(&chat.org_id, &chat.session_id, 0)
                .await
                .unwrap();
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].payload_json["reason"], expected);
            db.cleanup().await;
        }
    }

    #[tokio::test]
    async fn worker_completion_requires_live_owner_and_rolls_back_on_event_failure() {
        use dispatch_core::{ChatMessageId, ChatMessageRole, ChatMessageStatus};
        use dispatch_server::owner::backend::AppendChatMessageInput;

        let Some(db) = TestDb::setup().await else {
            return;
        };
        let Claims { backend, chat, .. } = claim_both(&db).await;
        let peer = PostgresOwnerBackend::new(db.repos());
        let input = CompleteChatTurnInput {
            org_id: chat.org_id.clone(),
            session_id: chat.session_id.clone(),
            turn_id: chat.id.clone(),
            status: ChatTurnStatus::Completed,
            agent_message: Some(AppendChatMessageInput {
                id: ChatMessageId::new("chat_reply").unwrap(),
                org_id: chat.org_id.clone(),
                session_id: chat.session_id.clone(),
                role: ChatMessageRole::Agent,
                content: "late reply".into(),
                model: None,
                status: ChatMessageStatus::Completed,
            }),
            checkpoint_ref: None,
            error_summary: None,
            mark_needs_attention: false,
        };
        let generation = Some(chat.claim_generation);
        assert!(matches!(
            peer.complete_chat_turn_checked(&input, false, generation)
                .await,
            Err(OwnerError::Conflict(_))
        ));
        sqlx::query("ALTER TABLE agent_chat_events ADD CONSTRAINT reject_event CHECK (false)")
            .execute(&db.pool)
            .await
            .unwrap();
        assert!(
            backend
                .complete_chat_turn_checked(&input, false, generation)
                .await
                .is_err()
        );
        sqlx::query("ALTER TABLE agent_chat_events DROP CONSTRAINT reject_event")
            .execute(&db.pool)
            .await
            .unwrap();
        assert_eq!(
            backend
                .get_chat_turn(&chat.org_id, &chat.session_id, &chat.id)
                .await
                .unwrap()
                .unwrap(),
            chat
        );
        sqlx::query(
            "UPDATE agent_chat_turns SET leased_until = clock_timestamp() - interval '1 second'",
        )
        .execute(&db.pool)
        .await
        .unwrap();
        assert!(matches!(
            backend
                .complete_chat_turn_checked(&input, false, generation)
                .await,
            Err(OwnerError::Conflict(_))
        ));
        let stored = backend
            .get_chat_turn(&chat.org_id, &chat.session_id, &chat.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.status, ChatTurnStatus::Running);
        assert!(stored.agent_message_id.is_none());
        assert!(
            backend
                .list_chat_messages_for_session(&chat.org_id, &chat.session_id)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            backend
                .list_chat_events_since(&chat.org_id, &chat.session_id, 0)
                .await
                .unwrap()
                .is_empty()
        );
        db.cleanup().await;
    }

    #[tokio::test]
    async fn dropped_advisory_lock_during_renewal_is_retryable_for_live_claims() {
        let Some(db) = TestDb::setup().await else {
            return;
        };
        let Claims {
            backend,
            chat,
            comms,
        } = claim_both(&db).await;
        let key: i64 = sqlx::query_scalar("SELECT lease_owner FROM agent_chat_turns")
            .fetch_one(&db.pool)
            .await
            .unwrap();
        for is_chat in [true, false] {
            // Block renewal after its connection check, then drop the exclusive
            // lock while leaving the unexpired turn and its owner untouched.
            let mut tx = db.pool.begin().await.unwrap();
            let table = if is_chat {
                "agent_chat_turns"
            } else {
                "agent_comms_turns"
            };
            sqlx::query(&format!("SELECT id FROM {table} FOR UPDATE"))
                .execute(&mut *tx)
                .await
                .unwrap();
            let renew = async || {
                if is_chat {
                    backend
                        .renew_chat_turn_lease(&chat)
                        .await
                        .map(|renewal| renewal == ChatLeaseRenewal::Renewed)
                } else {
                    backend
                        .renew_comms_turn_lease(
                            &comms.org_id,
                            &comms.room_id,
                            &comms.id,
                            ChronoDuration::seconds(60),
                        )
                        .await
                }
            };
            let disconnect = async {
                while !sqlx::query_scalar::<_, bool>(
                    "SELECT EXISTS (SELECT FROM pg_locks WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))"
                ).fetch_one(&mut *tx).await.unwrap() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                disconnect_owner(&db, key).await;
                tx.rollback().await.unwrap();
            };
            let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(renew(), disconnect)
            })
            .await
            .unwrap();
            assert!(matches!(result, Err(OwnerError::ServiceUnavailable(_))));
            assert!(renew().await.unwrap());
        }
        db.cleanup().await;
    }

    #[tokio::test]
    async fn reconnect_replaces_only_the_stale_bigint_lease_holder() {
        let Some(db) = TestDb::setup().await else {
            return;
        };
        let Claims {
            backend,
            chat,
            comms,
        } = claim_both(&db).await;
        let key: i64 = sqlx::query_scalar("SELECT lease_owner FROM agent_comms_turns")
            .fetch_one(&db.pool)
            .await
            .unwrap();
        assert!(backend.requeue_claimed_chat_turn(&chat).await.unwrap());
        disconnect_owner(&db, key).await;

        // Simulate a dead client whose server-side session still owns our exact key.
        let mut stale = db.pool.acquire().await.unwrap().detach();
        sqlx::query("SELECT pg_advisory_lock($1)")
            .bind(key)
            .execute(&mut stale)
            .await
            .unwrap();
        // The two-int namespace can have identical classid/objid in pg_locks.
        let mut unrelated = db.pool.begin().await.unwrap();
        sqlx::query("SELECT pg_advisory_xact_lock($1, $2)")
            .bind((key >> 32) as i32)
            .bind(key as i32)
            .execute(&mut *unrelated)
            .await
            .unwrap();
        // Exercise the ping path after the cached success has aged out.
        tokio::time::sleep(Duration::from_secs(1)).await;
        let reclaimed = tokio::time::timeout(
            Duration::from_secs(2),
            backend.claim_next_queued_chat_turn(&chat.org_id, &chat.session_id),
        )
        .await
        .expect("reconnect must not wait for TCP keepalive or lease expiry")
        .unwrap()
        .claimed
        .unwrap();
        assert_eq!(reclaimed.id, chat.id);
        assert!(sqlx::query("SELECT 1").execute(&mut stale).await.is_err());
        unrelated.commit().await.unwrap();

        // A peer checking for orphans must survive a reconnect on the same key.
        disconnect_owner(&db, key).await;
        let mut probe = db.pool.begin().await.unwrap();
        sqlx::query("SELECT pg_advisory_xact_lock_shared($1)")
            .bind(key)
            .execute(&mut *probe)
            .await
            .unwrap();
        assert!(matches!(
            tokio::time::timeout(
                Duration::from_secs(2),
                backend.renew_chat_turn_lease(&reclaimed)
            )
            .await,
            Ok(Err(OwnerError::ServiceUnavailable(_)))
        ));
        probe.commit().await.unwrap();
        assert!(
            backend
                .renew_comms_turn_lease(
                    &comms.org_id,
                    &comms.room_id,
                    &comms.id,
                    ChronoDuration::seconds(60)
                )
                .await
                .unwrap()
        );
        db.cleanup().await;
    }

    #[tokio::test]
    async fn migration_0019_claim_generation_and_shutdown_requeue_fence_stale_workers() {
        let Some(db) = TestDb::setup().await else {
            return;
        };
        let Claims {
            backend,
            mut chat,
            comms,
        } = claim_both(&db).await;
        let peer = PostgresOwnerBackend::new(db.repos());
        let org = &chat.org_id;
        let session = &chat.session_id;
        let room = &comms.room_id;
        assert!(!peer.requeue_claimed_chat_turn(&chat).await.unwrap());
        assert!(backend.requeue_claimed_chat_turn(&chat).await.unwrap());
        let queued = backend
            .get_chat_turn(org, session, &chat.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(queued.status, ChatTurnStatus::Queued);
        assert!(queued.leased_until.is_none() && queued.started_at.is_none());
        let current = backend
            .claim_next_queued_chat_turn(org, session)
            .await
            .unwrap()
            .claimed
            .unwrap();
        assert_eq!(current.claim_generation, chat.claim_generation + 1);
        // Force the stale record's timestamp to match, simulating identical clock readings.
        chat.started_at = current.started_at;
        assert_eq!(
            backend.renew_chat_turn_lease(&chat).await.unwrap(),
            ChatLeaseRenewal::Lost
        );
        assert!(!backend.requeue_claimed_chat_turn(&chat).await.unwrap());
        assert_eq!(
            backend.renew_chat_turn_lease(&current).await.unwrap(),
            ChatLeaseRenewal::Renewed
        );
        assert_eq!(
            peer.renew_chat_turn_lease(&current).await.unwrap(),
            ChatLeaseRenewal::Lost
        );

        assert!(!peer.requeue_claimed_comms_turn(&comms).await.unwrap());
        assert!(backend.requeue_claimed_comms_turn(&comms).await.unwrap());
        assert!(!backend.requeue_claimed_comms_turn(&comms).await.unwrap());
        let ClaimNextCommsTurnResult::Claimed {
            room: updated,
            turn,
        } = backend
            .claim_next_queued_comms_turn_with_lease(org, room, Some(ChronoDuration::seconds(10)))
            .await
            .unwrap()
        else {
            panic!("expected reclaimed turn")
        };
        assert_eq!(updated.turn_count, 1);
        assert_eq!(comms.id, turn.id);
        assert!(
            !peer
                .renew_comms_turn_lease(org, room, &turn.id, ChronoDuration::seconds(60))
                .await
                .unwrap()
        );
        assert!(
            backend
                .renew_comms_turn_lease(org, room, &turn.id, ChronoDuration::seconds(60))
                .await
                .unwrap()
        );
        assert!(
            !peer
                .fail_stale_running_comms_turn_if_expired(
                    org,
                    room,
                    &turn.id,
                    Utc::now() + ChronoDuration::days(1),
                    ChronoDuration::zero(),
                    "expired"
                )
                .await
                .unwrap()
        );
        sqlx::query(
            "UPDATE agent_comms_turns SET leased_until = clock_timestamp() - interval '1 second'",
        )
        .execute(&db.pool)
        .await
        .unwrap();
        assert!(
            !backend
                .renew_comms_turn_lease(org, room, &turn.id, ChronoDuration::seconds(60))
                .await
                .unwrap()
        );
        assert!(
            peer.fail_stale_running_comms_turn_if_expired(
                org,
                room,
                &turn.id,
                Utc::now() - ChronoDuration::days(1),
                ChronoDuration::zero(),
                "expired"
            )
            .await
            .unwrap()
        );
        let cleared: bool = sqlx::query_scalar("SELECT lease_owner IS NULL FROM agent_comms_turns")
            .fetch_one(&db.pool)
            .await
            .unwrap();
        assert!(cleared);
        db.cleanup().await;
    }

    #[tokio::test]
    async fn comms_fallback_and_mentions_require_the_live_claim_in_the_append_transaction() {
        use dispatch_core::{CommsMessageSenderKind, RoomMessageId, RoomTurnId};
        use dispatch_server::owner::backend::{AppendCommsMessageInput, EnqueueCommsTurnInput};

        let Some(db) = TestDb::setup().await else {
            return;
        };
        let Claims { backend, comms, .. } = claim_both(&db).await;
        let peer = PostgresOwnerBackend::new(db.repos());
        let org = &comms.org_id;
        let room = &comms.room_id;
        let message = AppendCommsMessageInput {
            id: RoomMessageId::new("reply").unwrap(),
            org_id: org.clone(),
            room_id: room.clone(),
            sender_kind: CommsMessageSenderKind::Agent,
            sender_agent_id: Some(comms.target_agent_id.clone()),
            turn_id: Some(comms.id.clone()),
            content: "Follow up".into(),
            mentioned_agent_ids: vec![comms.target_agent_id.clone()],
            model: None,
            tool_summary_json: None,
            resume_from_owner_input: false,
            expected_escalation_card_id: None,
            require_no_escalation_card: false,
            allow_non_active_for_close: false,
            delivery_events: vec![],
        };
        let followups = [EnqueueCommsTurnInput {
            id: RoomTurnId::new("followup").unwrap(),
            org_id: org.clone(),
            room_id: room.clone(),
            target_agent_id: comms.target_agent_id.clone(),
            triggered_by_message_id: message.id.clone(),
        }];
        assert!(matches!(
            peer.append_comms_message_and_enqueue_turns_checked(&message, &followups, Some(&comms))
                .await,
            Err(OwnerError::Conflict(_))
        ));
        assert_eq!(
            backend.list_comms_messages(org, room).await.unwrap().len(),
            1
        );
        assert_eq!(backend.list_comms_turns(org, room).await.unwrap().len(), 1);
        // There is no intervening heartbeat after the provider returns.
        let key: i64 = sqlx::query_scalar("SELECT lease_owner FROM agent_comms_turns")
            .fetch_one(&db.pool)
            .await
            .unwrap();
        disconnect_owner(&db, key).await;
        let save = || {
            backend.append_comms_message_and_enqueue_turns_checked(
                &message,
                &followups,
                Some(&comms),
            )
        };
        let appended = match save().await {
            Err(OwnerError::ServiceUnavailable(_)) => save().await.unwrap(),
            other => other.unwrap(),
        };
        assert!(!appended.already_existed);
        assert_eq!(appended.enqueued_turns.len(), 1);
        db.cleanup().await;
    }

    #[tokio::test]
    async fn migration_0019_shared_probes_and_reconnect_preserve_live_claims() {
        let Some(db) = TestDb::setup().await else {
            return;
        };
        let Claims {
            backend,
            chat,
            comms,
        } = claim_both(&db).await;
        let peer = PostgresOwnerBackend::new(db.repos());
        let key: i64 = sqlx::query_scalar(
            "SELECT c.lease_owner FROM agent_chat_turns c JOIN agent_comms_turns r USING (lease_owner)"
        ).fetch_one(&db.pool).await.unwrap();
        let chat_recovery = CompleteChatTurnInput {
            org_id: chat.org_id.clone(),
            session_id: chat.session_id.clone(),
            turn_id: chat.id.clone(),
            status: ChatTurnStatus::Interrupted,
            error_summary: Some("recovered".into()),
            agent_message: None,
            checkpoint_ref: None,
            mark_needs_attention: false,
        };
        let room_recovery = CompleteCommsTurnInput {
            org_id: comms.org_id.clone(),
            room_id: comms.room_id.clone(),
            turn_id: comms.id.clone(),
            status: CommsTurnStatus::Interrupted,
            error_message: Some("recovered".into()),
        };
        let renew_room = || {
            backend.renew_comms_turn_lease(
                &comms.org_id,
                &comms.room_id,
                &comms.id,
                ChronoDuration::seconds(120),
            )
        };
        disconnect_owner(&db, key).await;
        let renewed = backend.renew_chat_turn_lease(&chat).await;
        match renewed {
            Err(OwnerError::ServiceUnavailable(_)) => {
                assert_eq!(
                    backend.renew_chat_turn_lease(&chat).await.unwrap(),
                    ChatLeaseRenewal::Renewed
                )
            }
            other => assert_eq!(other.unwrap(), ChatLeaseRenewal::Renewed),
        }
        // Both kinds of heartbeat must reestablish the original key, even if
        // the other kind of turn was the one that created the session.
        disconnect_owner(&db, key).await;
        match renew_room().await {
            Err(OwnerError::ServiceUnavailable(_)) => assert!(renew_room().await.unwrap()),
            other => assert!(other.unwrap()),
        }
        let (chat_live, room_live, chat_check, room_check) = tokio::join!(
            backend.renew_chat_turn_lease(&chat),
            renew_room(),
            peer.complete_chat_turn_checked(&chat_recovery, true, None),
            peer.transition_comms_turn(&room_recovery, true),
        );
        assert_eq!(chat_live.unwrap(), ChatLeaseRenewal::Renewed);
        assert!(room_live.unwrap());
        assert!(matches!(chat_check, Err(OwnerError::Conflict(_))));
        assert!(!room_check.unwrap().unwrap().1);

        disconnect_owner(&db, key).await;
        // Keep another recovery probe open across both transactions. An
        // exclusive probe would mistake it for the original live owner.
        let mut probe = db.pool.begin().await.unwrap();
        sqlx::query("SELECT pg_advisory_xact_lock_shared($1)")
            .bind(key)
            .execute(&mut *probe)
            .await
            .unwrap();
        let (chat_check, room_check) = tokio::join!(
            peer.complete_chat_turn_checked(&chat_recovery, true, None),
            peer.transition_comms_turn(&room_recovery, true),
        );
        assert_eq!(chat_check.unwrap().1.status, ChatTurnStatus::Interrupted);
        let (room, won) = room_check.unwrap().unwrap();
        assert!(won);
        assert_eq!(room.status, CommsTurnStatus::Interrupted);
        probe.rollback().await.unwrap();
        assert!(
            !peer
                .transition_comms_turn(&room_recovery, false)
                .await
                .unwrap()
                .unwrap()
                .1
        );
        assert_eq!(
            backend.renew_chat_turn_lease(&chat).await.unwrap(),
            ChatLeaseRenewal::Lost
        );
        assert!(!renew_room().await.unwrap());
        db.cleanup().await;
    }
}

#[tokio::test]
async fn roster_repository_enforces_runtime_check_cross_org_isolation_and_acyclicity() {
    let Some(db) = TestDb::setup().await else {
        return;
    };
    let roster_repo = db.repos().roster();

    let org_a = OrgId::new("org_alpha").unwrap();
    let org_b = OrgId::new("org_beta").unwrap();
    let team_a = TeamId::new("team_alpha").unwrap();
    let team_b = TeamId::new("team_beta").unwrap();

    roster_repo
        .create_organization(&Organization::new(org_a.clone(), "Alpha Org", "alpha-org").unwrap())
        .await
        .unwrap();
    roster_repo
        .create_organization(&Organization::new(org_b.clone(), "Beta Org", "beta-org").unwrap())
        .await
        .unwrap();
    roster_repo
        .create_team(&Team::new(team_a.clone(), org_a.clone(), "Platform", "PLAT").unwrap())
        .await
        .unwrap();
    roster_repo
        .create_team(&Team::new(team_b.clone(), org_b.clone(), "Ops", "OPS").unwrap())
        .await
        .unwrap();

    // Case-insensitive duplicate team key within the same org is rejected by Postgres index.
    let dup_team = Team::new(
        TeamId::new("team_alpha_2").unwrap(),
        org_a.clone(),
        "Duplicate Key",
        "plat",
    )
    .unwrap();
    assert!(matches!(
        roster_repo.create_team(&dup_team).await,
        Err(DbError::Conflict(_))
    ));

    // Cross-org team assignment is rejected by composite FK (org_id, team_id).
    let cross_org_agent = Agent::new(
        AgentId::new("agent_cross").unwrap(),
        org_a.clone(),
        team_b.clone(),
        "Cross Agent",
        "engineer",
        RuntimeKind::Codex,
    )
    .unwrap();
    assert!(matches!(
        roster_repo.create_agent(&cross_org_agent).await,
        Err(DbError::Conflict(_))
    ));

    let mgr_id = AgentId::new("agent_mgr").unwrap();
    let worker_id = AgentId::new("agent_antigravity").unwrap();
    let host_id = HostId::new("host_worker_1").unwrap();

    let manager = Agent::new(
        mgr_id.clone(),
        org_a.clone(),
        team_a.clone(),
        "Lead Engineer",
        "lead",
        RuntimeKind::Codex,
    )
    .unwrap()
    .with_permissions([ActionType::ManageTickets, ActionType::ReadRepo]);

    let antigravity_worker = Agent::new_with_host(
        worker_id.clone(),
        org_a.clone(),
        team_a.clone(),
        "Antigravity Worker",
        "builder",
        RuntimeKind::Antigravity,
        host_id.clone(),
    )
    .unwrap()
    .with_manager(mgr_id.clone())
    .unwrap()
    .with_credentials([CredentialId::new("cred_repo").unwrap()])
    .with_permissions([ActionType::ReadRepo, ActionType::RunTests]);

    roster_repo.create_agent(&manager).await.unwrap();
    roster_repo.create_agent(&antigravity_worker).await.unwrap();

    // Migration 0006 rejects the removed legacy `'hermes'` runtime_kind at the DB CHECK constraint.
    let legacy_runtime_err = sqlx::query(
        r#"
        INSERT INTO agents (id, org_id, team_id, name, role, runtime_kind, host_id)
        VALUES ('agent_legacy_rejected', $1, $2, 'Legacy Worker', 'builder', 'hermes', $3)
        "#,
    )
    .bind(org_a.as_str())
    .bind(team_a.as_str())
    .bind(host_id.as_str())
    .execute(&db.pool)
    .await
    .expect_err("agents_runtime_kind_check must reject legacy runtime_kind");
    let db_err = legacy_runtime_err
        .as_database_error()
        .expect("expected PostgreSQL database error");
    assert_eq!(db_err.code().as_deref(), Some("23514"));
    assert_eq!(db_err.constraint(), Some("agents_runtime_kind_check"));

    // Clearing and re-binding optional host_id succeeds cleanly on supported runtimes.
    assert!(
        roster_repo
            .update_agent_host(&org_a, &worker_id, None)
            .await
            .unwrap()
    );
    assert!(
        roster_repo
            .update_agent_host(&org_a, &worker_id, Some(&host_id))
            .await
            .unwrap()
    );

    // Cross-org reads and mutations must be isolated.
    assert!(
        roster_repo
            .get_team(&org_b, &team_a)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        roster_repo
            .get_agent(&org_b, &worker_id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        !roster_repo
            .update_agent_status(&org_b, &worker_id, AgentStatus::Disabled)
            .await
            .unwrap()
    );
    assert!(matches!(
        roster_repo.set_agent_manager(&org_b, &mgr_id, None).await,
        Err(DbError::NotFound {
            entity: "agent",
            ..
        })
    ));

    // Setting manager to create a reporting cycle fails closed transactionally.
    let cycle_err = roster_repo
        .set_agent_manager(&org_a, &mgr_id, Some(&worker_id))
        .await
        .expect_err("reporting cycle must be rejected");
    assert!(matches!(cycle_err, DbError::Roster(_)));

    // Updating status and hydrating the full OrgRoster succeeds.
    assert!(
        roster_repo
            .update_agent_status(&org_a, &worker_id, AgentStatus::Paused)
            .await
            .unwrap()
    );
    let hydrated = roster_repo.load_org_roster(&org_a).await.unwrap();
    assert_eq!(
        hydrated.agent(&worker_id).unwrap().status(),
        AgentStatus::Paused
    );
    assert_eq!(
        hydrated.agent(&worker_id).unwrap().reports_to(),
        Some(&mgr_id)
    );
    assert_eq!(
        hydrated.agent(&worker_id).unwrap().host_id(),
        Some(&host_id)
    );

    db.cleanup().await;
}

#[tokio::test]
async fn policy_and_scope_repositories_persist_org_and_environment_tiers_and_block_widening() {
    let Some(db) = TestDb::setup().await else {
        return;
    };
    let repos = db.repos();

    let org_a = OrgId::new("org_policy_a").unwrap();
    let org_b = OrgId::new("org_policy_b").unwrap();
    let product_a = ProductId::new("prod_policy_a").unwrap();
    let project_id = ProjectId::new("project_policy_1").unwrap();
    let parent_ticket = TicketId::new("ticket_parent").unwrap();
    let child_ticket = TicketId::new("ticket_child").unwrap();

    repos
        .roster()
        .create_organization(&Organization::new(org_a.clone(), "Policy A", "policy-a").unwrap())
        .await
        .unwrap();
    repos
        .roster()
        .create_organization(&Organization::new(org_b.clone(), "Policy B", "policy-b").unwrap())
        .await
        .unwrap();

    let product_policy = sample_product_policy(&org_a, &product_a);
    repos
        .policy()
        .upsert_product(&sample_product(&org_a, &product_a))
        .await
        .unwrap();
    repos
        .policy()
        .upsert_product_policy(&product_policy)
        .await
        .unwrap();

    let loaded_policy = repos
        .policy()
        .get_product_policy(&org_a, &product_a)
        .await
        .unwrap()
        .expect("product policy exists");
    assert_eq!(loaded_policy, product_policy);
    assert!(
        repos
            .policy()
            .get_product_policy(&org_b, &product_a)
            .await
            .unwrap()
            .is_none()
    );

    // Cross-org overwrite of existing product policy must fail closed.
    let cross_org_policy = sample_product_policy(&org_b, &product_a);
    assert!(matches!(
        repos
            .policy()
            .upsert_product_policy(&cross_org_policy)
            .await,
        Err(DbError::Conflict(_))
    ));

    let now = Utc::now();
    repos
        .work()
        .create_project(&ProjectRecord {
            id: project_id.clone(),
            org_id: org_a.clone(),
            product_id: product_a.clone(),
            title: "Ship DB persistence".into(),
            description: "Persist policy scopes".into(),
            status: ProjectStatus::Active,
            usage: ProjectUsage::default(),
            created_at: now,
            updated_at: now,
        })
        .await
        .unwrap();

    let project_scope = ProjectScope::derive(
        project_id.clone(),
        &product_policy,
        PolicyScope::new(
            [RepoIdentifier::parse("example-org/dispatch").unwrap()],
            [
                TargetEnvironment::new("dev-sandbox", EnvironmentTier::Development).unwrap(),
                TargetEnvironment::new("staging-eu", EnvironmentTier::Staging).unwrap(),
            ],
            [
                ActionType::ReadRepo,
                ActionType::CreateBranch,
                ActionType::PushCode,
                ActionType::RunTests,
                ActionType::DeployStaging,
            ],
        )
        .unwrap(),
    )
    .unwrap();
    repos
        .policy()
        .upsert_project_scope(&project_scope)
        .await
        .unwrap();
    assert_eq!(
        repos
            .policy()
            .get_project_scope(&org_a, &project_id)
            .await
            .unwrap(),
        Some(project_scope.clone())
    );
    assert!(
        repos
            .policy()
            .get_project_scope(&org_b, &project_id)
            .await
            .unwrap()
            .is_none()
    );

    repos
        .work()
        .create_ticket(&TicketRecord {
            id: parent_ticket.clone(),
            org_id: org_a.clone(),
            product_id: product_a.clone(),
            project_id: project_id.clone(),
            parent_ticket_id: None,
            assigned_agent_id: None,
            linear_issue_id: None,
            title: "Parent ticket".into(),
            description: String::new(),
            workflow: TicketWorkflow::new(TicketStage::Ready).unwrap(),
            created_at: now,
            updated_at: now,
        })
        .await
        .unwrap();
    repos
        .work()
        .create_ticket(&TicketRecord {
            id: child_ticket.clone(),
            org_id: org_a.clone(),
            product_id: product_a.clone(),
            project_id: project_id.clone(),
            parent_ticket_id: Some(parent_ticket.clone()),
            assigned_agent_id: None,
            linear_issue_id: None,
            title: "Child ticket".into(),
            description: String::new(),
            workflow: TicketWorkflow::new(TicketStage::Backlog).unwrap(),
            created_at: now,
            updated_at: now,
        })
        .await
        .unwrap();

    let parent_scope = SubtaskScope::derive(
        parent_ticket.clone(),
        &project_scope,
        PolicyScope::new(
            [RepoIdentifier::parse("example-org/dispatch").unwrap()],
            [TargetEnvironment::new("staging-eu", EnvironmentTier::Staging).unwrap()],
            [
                ActionType::ReadRepo,
                ActionType::PushCode,
                ActionType::RunTests,
            ],
        )
        .unwrap(),
    )
    .unwrap();
    repos
        .policy()
        .upsert_subtask_scope(&parent_scope)
        .await
        .unwrap();

    let child_scope = parent_scope
        .narrow_child(
            child_ticket.clone(),
            PolicyScope::new(
                [RepoIdentifier::parse("example-org/dispatch").unwrap()],
                [],
                [ActionType::ReadRepo, ActionType::RunTests],
            )
            .unwrap(),
        )
        .unwrap();
    repos
        .policy()
        .upsert_subtask_scope(&child_scope)
        .await
        .unwrap();

    let loaded_child = repos
        .policy()
        .get_subtask_scope(&org_a, &child_ticket)
        .await
        .unwrap()
        .expect("child subtask scope exists");
    assert_eq!(loaded_child, child_scope);
    assert_eq!(loaded_child.parent_ticket_id(), Some(&parent_ticket));
    assert!(
        repos
            .policy()
            .get_subtask_scope(&org_b, &child_ticket)
            .await
            .unwrap()
            .is_none()
    );

    // Direct SQL check confirming explicit environment_tier values were stored.
    let tiers: Vec<String> = sqlx::query_scalar(
        "SELECT environment_tier FROM product_policy_environments WHERE product_id = $1 ORDER BY environment_tier",
    )
    .bind(product_a.as_str())
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(tiers, vec!["development", "production", "staging"]);

    // Narrowing parent ProductPolicy in a way that invalidates existing ProjectScope fails closed.
    let narrowed_product = ProductPolicy {
        scope: PolicyScope::new(
            [RepoIdentifier::parse("example-org/dispatch").unwrap()],
            [TargetEnvironment::new("dev-sandbox", EnvironmentTier::Development).unwrap()],
            [ActionType::ReadRepo],
        )
        .unwrap(),
        ..product_policy.clone()
    };
    assert!(matches!(
        repos
            .policy()
            .upsert_product_policy(&narrowed_product)
            .await,
        Err(DbError::Policy(_))
    ));
    // Existing ProjectScope and SubtaskScope remain readable after the rejected parent narrowing.
    assert_eq!(
        repos
            .policy()
            .get_subtask_scope(&org_a, &child_ticket)
            .await
            .unwrap(),
        Some(child_scope)
    );

    // NULL element or non-1-based array in subtask_scopes.ancestor_ticket_ids must be rejected by CHECK.
    let null_anc_res = sqlx::query(
        "UPDATE subtask_scopes SET ancestor_ticket_ids = ARRAY[NULL]::TEXT[] WHERE ticket_id = $1",
    )
    .bind(child_ticket.as_str())
    .execute(&db.pool)
    .await;
    assert!(null_anc_res.is_err());

    // If tickets.parent_ticket_id drifts out of sync with subtask_scopes.parent_ticket_id,
    // get_subtask_scope fails closed with PolicyError::ParentSubtaskMismatch.
    sqlx::query("UPDATE tickets SET parent_ticket_id = NULL WHERE id = $1")
        .bind(child_ticket.as_str())
        .execute(&db.pool)
        .await
        .unwrap();
    assert!(matches!(
        repos
            .policy()
            .get_subtask_scope(&org_a, &child_ticket)
            .await,
        Err(DbError::Policy(
            dispatch_core::PolicyError::ParentSubtaskMismatch { .. }
        ))
    ));

    db.cleanup().await;
}

#[tokio::test]
async fn linear_status_mappings_routines_decisions_questions_and_artifacts_roundtrip() {
    let Some(db) = TestDb::setup().await else {
        return;
    };
    let repos = db.repos();
    let now = Utc::now();

    let org_id = OrgId::new("org_ops").unwrap();
    let other_org = OrgId::new("org_ops_other").unwrap();
    let team_id = TeamId::new("team_ops").unwrap();
    let product_id = ProductId::new("prod_ops").unwrap();
    let agent_id = AgentId::new("agent_ops").unwrap();
    let project_id = ProjectId::new("project_ops").unwrap();
    let ticket_id = TicketId::new("ticket_ops").unwrap();

    repos
        .roster()
        .create_organization(&Organization::new(org_id.clone(), "Ops", "ops").unwrap())
        .await
        .unwrap();
    repos
        .roster()
        .create_organization(
            &Organization::new(other_org.clone(), "Other Ops", "other-ops").unwrap(),
        )
        .await
        .unwrap();
    repos
        .roster()
        .create_team(&Team::new(team_id.clone(), org_id.clone(), "Ops Team", "OPS").unwrap())
        .await
        .unwrap();
    repos
        .roster()
        .create_agent(
            &Agent::new(
                agent_id.clone(),
                org_id.clone(),
                team_id.clone(),
                "Ops Bot",
                "operator",
                RuntimeKind::Codex,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    repos
        .policy()
        .upsert_product(&sample_product(&org_id, &product_id))
        .await
        .unwrap();
    repos
        .policy()
        .upsert_product_policy(&sample_product_policy(&org_id, &product_id))
        .await
        .unwrap();
    repos
        .work()
        .create_project(&ProjectRecord {
            id: project_id.clone(),
            org_id: org_id.clone(),
            product_id: product_id.clone(),
            title: "Ops Project".into(),
            description: "Track mappings and decisions".into(),
            status: ProjectStatus::Active,
            usage: ProjectUsage::default(),
            created_at: now,
            updated_at: now,
        })
        .await
        .unwrap();

    // Linear team status mappings
    let mapping_backlog = LinearTeamStatusMapping {
        org_id: org_id.clone(),
        team_id: team_id.clone(),
        stage: TicketStage::Backlog,
        linear_state_id: "lin_state_backlog".into(),
        linear_state_name: "Backlog".into(),
        linear_state_type: "backlog".into(),
    };
    let mapping_ready = LinearTeamStatusMapping {
        org_id: org_id.clone(),
        team_id: team_id.clone(),
        stage: TicketStage::Ready,
        linear_state_id: "lin_state_ready".into(),
        linear_state_name: "Todo".into(),
        linear_state_type: "unstarted".into(),
    };
    repos
        .linear_status_mappings()
        .replace_team_mappings(
            &org_id,
            &team_id,
            &[mapping_backlog.clone(), mapping_ready.clone()],
        )
        .await
        .unwrap();
    assert_eq!(
        repos
            .linear_status_mappings()
            .find_by_stage(&org_id, &team_id, TicketStage::Ready)
            .await
            .unwrap(),
        Some(mapping_ready.clone())
    );
    assert!(
        repos
            .linear_status_mappings()
            .find_by_stage(&other_org, &team_id, TicketStage::Ready)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        repos
            .linear_status_mappings()
            .find_by_linear_state(&org_id, &team_id, "lin_state_backlog")
            .await
            .unwrap(),
        Some(mapping_backlog)
    );
    let mapping_in_progress = LinearTeamStatusMapping {
        org_id: org_id.clone(),
        team_id: team_id.clone(),
        stage: TicketStage::InProgress,
        linear_state_id: "lin_state_in_progress".into(),
        linear_state_name: "In Progress".into(),
        linear_state_type: "started".into(),
    };
    repos
        .linear_status_mappings()
        .upsert_mapping(&mapping_in_progress)
        .await
        .unwrap();
    assert_eq!(
        repos
            .linear_status_mappings()
            .find_by_stage(&org_id, &team_id, TicketStage::InProgress)
            .await
            .unwrap(),
        Some(mapping_in_progress)
    );
    assert!(matches!(
        repos
            .linear_status_mappings()
            .upsert_mapping(&LinearTeamStatusMapping {
                org_id: other_org.clone(),
                team_id: team_id.clone(),
                stage: TicketStage::Done,
                linear_state_id: "lin_state_done".into(),
                linear_state_name: "Done".into(),
                linear_state_type: "completed".into(),
            })
            .await,
        Err(DbError::NotFound { entity: "team", .. })
    ));

    // Project atomic additive usage deltas and negative-delta rejection
    let u1 = repos
        .work()
        .record_project_usage_delta(
            &org_id,
            &project_id,
            ProjectUsage {
                active_secs: 120,
                attempts: 1,
                review_rounds: 0,
            },
        )
        .await
        .unwrap()
        .expect("project usage updated");
    assert_eq!(u1.active_secs, 120);
    let u2 = repos
        .work()
        .record_project_usage_delta(
            &org_id,
            &project_id,
            ProjectUsage {
                active_secs: 30,
                attempts: 2,
                review_rounds: 1,
            },
        )
        .await
        .unwrap()
        .expect("second delta accumulated");
    assert_eq!(
        u2,
        ProjectUsage {
            active_secs: 150,
            attempts: 3,
            review_rounds: 1,
        }
    );
    assert!(matches!(
        repos
            .work()
            .record_project_usage_delta(
                &org_id,
                &project_id,
                ProjectUsage {
                    active_secs: -1,
                    attempts: 0,
                    review_rounds: 0,
                },
            )
            .await,
        Err(DbError::Guardrail(_))
    ));
    assert!(
        repos
            .work()
            .record_project_usage_delta(
                &other_org,
                &project_id,
                ProjectUsage {
                    active_secs: 10,
                    attempts: 0,
                    review_rounds: 0,
                },
            )
            .await
            .unwrap()
            .is_none()
    );

    // Routines
    let routine = RoutineRecord {
        id: "routine_nightly".into(),
        org_id: org_id.clone(),
        product_id: product_id.clone(),
        project_id: Some(project_id.clone()),
        assigned_agent_id: Some(agent_id.clone()),
        name: "Nightly audit".into(),
        schedule_cron: "0 2 * * *".into(),
        prompt_template: "Run nightly checks".into(),
        enabled: true,
        last_run_at: None,
        next_run_at: Some(now + ChronoDuration::hours(2)),
        created_at: now,
        updated_at: now,
    };
    repos.work().create_routine(&routine).await.unwrap();
    assert!(
        !repos
            .work()
            .set_routine_enabled(&other_org, "routine_nightly", false)
            .await
            .unwrap()
    );
    assert!(
        repos
            .work()
            .set_routine_enabled(&org_id, "routine_nightly", false)
            .await
            .unwrap()
    );
    let loaded_routine = repos
        .work()
        .get_routine(&org_id, "routine_nightly")
        .await
        .unwrap()
        .unwrap();
    assert!(!loaded_routine.enabled);
    assert!(
        repos
            .work()
            .get_routine(&other_org, "routine_nightly")
            .await
            .unwrap()
            .is_none()
    );

    // Blocked ticket workflow roundtrip
    let mut workflow =
        TicketWorkflow::new_with_kind(TicketStage::InProgress, TicketKind::NonCode).unwrap();
    workflow
        .block(
            "Awaiting operator confirmation",
            "operator",
            "Answer question",
        )
        .unwrap();
    repos
        .work()
        .create_ticket(&TicketRecord {
            id: ticket_id.clone(),
            org_id: org_id.clone(),
            product_id: product_id.clone(),
            project_id: project_id.clone(),
            parent_ticket_id: None,
            assigned_agent_id: Some(agent_id.clone()),
            linear_issue_id: Some("lin_issue_1".into()),
            title: "Verify infra plan".into(),
            description: String::new(),
            workflow: workflow.clone(),
            created_at: now,
            updated_at: now,
        })
        .await
        .unwrap();
    let loaded_ticket = repos
        .work()
        .get_ticket(&org_id, &ticket_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(loaded_ticket.workflow, workflow);
    assert!(
        repos
            .work()
            .get_ticket(&other_org, &ticket_id)
            .await
            .unwrap()
            .is_none()
    );

    // Ticket workflow guards: reject kind mutation, illegal jumps, and exits from Done.
    let mut wrong_kind_wf =
        TicketWorkflow::new_with_kind(TicketStage::InProgress, TicketKind::Code).unwrap();
    wrong_kind_wf
        .block(
            "Awaiting operator confirmation",
            "operator",
            "Answer question",
        )
        .unwrap();
    assert!(matches!(
        repos
            .work()
            .update_ticket_workflow(&org_id, &ticket_id, &wrong_kind_wf)
            .await,
        Err(DbError::Conflict(_))
    ));
    // Unblock -> InProgress -> Done succeeds for NonCode, then exiting Done is rejected.
    let mut unblocked_wf = workflow.clone();
    unblocked_wf.unblock().unwrap();
    assert!(
        repos
            .work()
            .update_ticket_workflow(&org_id, &ticket_id, &unblocked_wf)
            .await
            .unwrap()
    );
    let illegal_jump =
        TicketWorkflow::new_with_kind(TicketStage::Backlog, TicketKind::NonCode).unwrap();
    assert!(matches!(
        repos
            .work()
            .update_ticket_workflow(&org_id, &ticket_id, &illegal_jump)
            .await,
        Err(DbError::Workflow(_))
    ));
    let mut done_wf = unblocked_wf.clone();
    done_wf.complete_non_code(true).unwrap();
    assert!(
        repos
            .work()
            .update_ticket_workflow(&org_id, &ticket_id, &done_wf)
            .await
            .unwrap()
    );
    assert!(matches!(
        repos
            .work()
            .update_ticket_workflow(&org_id, &ticket_id, &unblocked_wf)
            .await,
        Err(DbError::Workflow(_))
    ));

    // Decision card + exact-plan SHA approval roundtrip + atomic resolution
    let plan_sha = sha256_fill('a');
    let card_id = DecisionCardId::new("card_infra_1").unwrap();
    let mut card = DecisionCard::new(
        card_id.clone(),
        org_id.clone(),
        product_id.clone(),
        "Approve Terraform plan",
        DecisionCardKind::InfraExactPlanApproval {
            summary: "Add read replica".into(),
            target_environment: TargetEnvironment::new("prod-primary", EnvironmentTier::Production)
                .unwrap(),
            plan_sha256: plan_sha.clone(),
            artifact_ref: Some("artifacts/plans/plan-1.tfplan".into()),
        },
    )
    .unwrap()
    .with_context(
        Some(project_id.clone()),
        Some(ticket_id.clone()),
        Some(agent_id.clone()),
    )
    .unwrap();
    repos.decisions().create_decision_card(&card).await.unwrap();
    assert_eq!(
        repos
            .decisions()
            .list_pending_decision_cards(&org_id)
            .await
            .unwrap()
            .len(),
        1
    );

    // Mismatched immutable fields (tampered plan_sha256) cannot resolve a persisted card.
    let mut tampered_card = DecisionCard::new(
        card_id.clone(),
        org_id.clone(),
        product_id.clone(),
        "Approve Terraform plan",
        DecisionCardKind::InfraExactPlanApproval {
            summary: "Add read replica".into(),
            target_environment: TargetEnvironment::new("prod-primary", EnvironmentTier::Production)
                .unwrap(),
            plan_sha256: sha256_fill('f'),
            artifact_ref: Some("artifacts/plans/plan-1.tfplan".into()),
        },
    )
    .unwrap()
    .with_context(
        Some(project_id.clone()),
        Some(ticket_id.clone()),
        Some(agent_id.clone()),
    )
    .unwrap();
    tampered_card
        .approve_infra_exact_plan(sha256_fill('f'), None, "owner_1")
        .unwrap();
    assert!(matches!(
        repos
            .decisions()
            .resolve_decision_card(&tampered_card, now)
            .await,
        Err(DbError::Conflict(_))
    ));

    card.approve_infra_exact_plan(plan_sha.clone(), Some("verified diff".into()), "owner_1")
        .unwrap();
    assert!(
        repos
            .decisions()
            .resolve_decision_card(&card, now)
            .await
            .unwrap()
    );
    // Second concurrent resolution must be a no-op (returns false).
    assert!(
        !repos
            .decisions()
            .resolve_decision_card(&card, now)
            .await
            .unwrap()
    );
    let loaded_card = repos
        .decisions()
        .get_decision_card(&org_id, &card_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(loaded_card, card);
    assert!(
        repos
            .decisions()
            .get_decision_card(&other_org, &card_id)
            .await
            .unwrap()
            .is_none()
    );
    loaded_card
        .verify_infra_plan_approval(
            &org_id,
            &product_id,
            &TargetEnvironment::new("prod-primary", EnvironmentTier::Production).unwrap(),
            &plan_sha,
        )
        .unwrap();

    // Creating a pre-answered question with self-answer or untrimmed/invalid operator ID fails closed.
    let self_answered_create = PendingQuestionRecord {
        id: "pq_self_create".into(),
        org_id: org_id.clone(),
        product_id: product_id.clone(),
        project_id: Some(project_id.clone()),
        ticket_id: Some(ticket_id.clone()),
        execution_id: None,
        decision_card_id: Some(card_id.clone()),
        asked_by: Some(agent_id.clone()),
        question: "Self answered?".into(),
        options: vec![],
        status: PendingQuestionStatus::Answered,
        answer: Some("yes".into()),
        answered_by: Some("AGENT_OPS".into()),
        answered_at: Some(now),
        created_at: now,
        updated_at: now,
    };
    assert!(matches!(
        repos
            .decisions()
            .create_pending_question(&self_answered_create)
            .await,
        Err(DbError::Conflict(_))
    ));
    let untrimmed_answered_create = PendingQuestionRecord {
        id: "pq_untrimmed_create".into(),
        answered_by: Some(" owner_1 ".into()),
        ..self_answered_create
    };
    assert!(matches!(
        repos
            .decisions()
            .create_pending_question(&untrimmed_answered_create)
            .await,
        Err(DbError::Decision(_))
    ));

    // Pending question
    let question = PendingQuestionRecord {
        id: "pq_1".into(),
        org_id: org_id.clone(),
        product_id: product_id.clone(),
        project_id: Some(project_id.clone()),
        ticket_id: Some(ticket_id.clone()),
        execution_id: None,
        decision_card_id: Some(card_id),
        asked_by: Some(agent_id),
        question: "Proceed with maintenance window?".into(),
        options: vec!["yes".into(), "defer".into()],
        status: PendingQuestionStatus::Pending,
        answer: None,
        answered_by: None,
        answered_at: None,
        created_at: now,
        updated_at: now,
    };
    repos
        .decisions()
        .create_pending_question(&question)
        .await
        .unwrap();
    // Invalid operator ID, blank answer, self-answering, and cross-org answering are rejected.
    assert!(matches!(
        repos
            .decisions()
            .answer_pending_question(&org_id, "pq_1", "   ", "owner_1", now)
            .await,
        Err(DbError::Decision(_))
    ));
    assert!(matches!(
        repos
            .decisions()
            .answer_pending_question(&org_id, "pq_1", "yes", "bad operator\nid", now)
            .await,
        Err(DbError::Decision(_))
    ));
    assert!(matches!(
        repos
            .decisions()
            .answer_pending_question(&org_id, "pq_1", "yes", "AGENT_OPS", now)
            .await,
        Err(DbError::Conflict(_))
    ));
    assert!(matches!(
        repos
            .decisions()
            .update_pending_question_status(&org_id, "pq_1", PendingQuestionStatus::Pending)
            .await,
        Err(DbError::InvalidData(_))
    ));
    assert!(
        !repos
            .decisions()
            .answer_pending_question(&other_org, "pq_1", "yes", "owner_1", now)
            .await
            .unwrap()
    );
    assert!(
        repos
            .decisions()
            .answer_pending_question(&org_id, "pq_1", "yes", "owner_1", now)
            .await
            .unwrap()
    );
    assert!(
        !repos
            .decisions()
            .answer_pending_question(&org_id, "pq_1", "defer", "owner_1", now)
            .await
            .unwrap()
    );
    let loaded_q = repos
        .decisions()
        .get_pending_question(&org_id, "pq_1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(loaded_q.status, PendingQuestionStatus::Answered);
    assert_eq!(loaded_q.answer.as_deref(), Some("yes"));
    assert!(
        repos
            .decisions()
            .get_pending_question(&other_org, "pq_1")
            .await
            .unwrap()
            .is_none()
    );

    // Artifact with project_id set but product_id NULL must fail CHECK (prevents MATCH SIMPLE FK bypass).
    let invalid_artifact = ArtifactReference {
        id: "art_no_product".into(),
        org_id: org_id.clone(),
        product_id: None,
        project_id: Some(project_id.clone()),
        ticket_id: None,
        execution_id: None,
        kind: "execution_log".into(),
        object_key: "org_ops/logs/invalid.log".into(),
        content_type: "text/plain".into(),
        size_bytes: 128,
        sha256: sha256_fill('c'),
        metadata: json!({}),
        created_at: now,
        expires_at: None,
    };
    assert!(matches!(
        repos.artifacts().create(&invalid_artifact).await,
        Err(DbError::Conflict(_))
    ));

    // Artifact references + expiration purge
    let expired_artifact = ArtifactReference {
        id: "art_expired".into(),
        org_id: org_id.clone(),
        product_id: Some(product_id.clone()),
        project_id: Some(project_id.clone()),
        ticket_id: Some(ticket_id.clone()),
        execution_id: None,
        kind: "execution_log".into(),
        object_key: "org_ops/logs/expired.log".into(),
        content_type: "text/plain".into(),
        size_bytes: 2048,
        sha256: sha256_fill('b'),
        metadata: json!({"retention": "short"}),
        created_at: now - ChronoDuration::days(10),
        expires_at: Some(now - ChronoDuration::seconds(1)),
    };
    let live_artifact = ArtifactReference {
        id: "art_live".into(),
        org_id: org_id.clone(),
        product_id: Some(product_id),
        project_id: Some(project_id),
        ticket_id: Some(ticket_id.clone()),
        execution_id: None,
        kind: "plan".into(),
        object_key: "org_ops/plans/plan-1.tfplan".into(),
        content_type: "application/octet-stream".into(),
        size_bytes: 4096,
        sha256: plan_sha,
        metadata: json!({"format": "tfplan"}),
        created_at: now,
        expires_at: Some(now + ChronoDuration::days(30)),
    };
    repos.artifacts().create(&expired_artifact).await.unwrap();
    repos.artifacts().create(&live_artifact).await.unwrap();
    assert_eq!(
        repos
            .artifacts()
            .list_for_ticket(&org_id, &ticket_id)
            .await
            .unwrap()
            .len(),
        2
    );
    assert!(
        repos
            .artifacts()
            .list_for_ticket(&other_org, &ticket_id)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(repos.artifacts().purge_expired(now).await.unwrap(), 1);
    assert!(
        repos
            .artifacts()
            .get_by_id(&org_id, "art_expired")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        repos
            .artifacts()
            .get_by_id(&other_org, "art_live")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        repos
            .artifacts()
            .get_by_object_key(&org_id, "org_ops/plans/plan-1.tfplan")
            .await
            .unwrap()
            .unwrap()
            .id,
        "art_live"
    );
    assert!(
        repos
            .artifacts()
            .get_by_object_key(&other_org, "org_ops/plans/plan-1.tfplan")
            .await
            .unwrap()
            .is_none()
    );

    db.cleanup().await;
}

#[tokio::test]
async fn execution_runs_enforce_partial_unique_active_locks_and_rehydrate_locks_on_restart() {
    let Some(db) = TestDb::setup().await else {
        return;
    };
    let repos = db.repos();
    let now = Utc::now();

    let org_id = OrgId::new("org_exec").unwrap();
    let team_id = TeamId::new("team_exec").unwrap();
    let product_id = ProductId::new("prod_exec").unwrap();
    let project_active = ProjectId::new("project_exec_active").unwrap();
    let project_stopped = ProjectId::new("project_exec_stopped").unwrap();
    let t_root = TicketId::new("ticket_exec_root").unwrap();
    let t_child = TicketId::new("ticket_exec_child").unwrap();
    let t_free = TicketId::new("ticket_exec_free").unwrap();
    let host_worker = HostId::new("host_worker_shared").unwrap();
    let antigravity_a = AgentId::new("agent_antigravity_a").unwrap();
    let antigravity_b = AgentId::new("agent_antigravity_b").unwrap();
    let codex_1 = AgentId::new("agent_codex_1").unwrap();

    repos
        .roster()
        .create_organization(&Organization::new(org_id.clone(), "Exec", "exec").unwrap())
        .await
        .unwrap();
    repos
        .roster()
        .create_team(&Team::new(team_id.clone(), org_id.clone(), "Exec Team", "EXEC").unwrap())
        .await
        .unwrap();
    for agent in [
        Agent::new_with_host(
            antigravity_a.clone(),
            org_id.clone(),
            team_id.clone(),
            "Antigravity A",
            "builder",
            RuntimeKind::Antigravity,
            host_worker.clone(),
        )
        .unwrap(),
        Agent::new_with_host(
            antigravity_b.clone(),
            org_id.clone(),
            team_id.clone(),
            "Antigravity B",
            "builder",
            RuntimeKind::Antigravity,
            host_worker.clone(),
        )
        .unwrap(),
        Agent::new(
            codex_1.clone(),
            org_id.clone(),
            team_id.clone(),
            "Codex 1",
            "builder",
            RuntimeKind::Codex,
        )
        .unwrap(),
    ] {
        repos.roster().create_agent(&agent).await.unwrap();
    }

    let policy = sample_product_policy(&org_id, &product_id);
    repos
        .policy()
        .upsert_product(&sample_product(&org_id, &product_id))
        .await
        .unwrap();
    repos.policy().upsert_product_policy(&policy).await.unwrap();

    for gid in [&project_active, &project_stopped] {
        repos
            .work()
            .create_project(&ProjectRecord {
                id: gid.clone(),
                org_id: org_id.clone(),
                product_id: product_id.clone(),
                title: format!("Project {gid}"),
                description: String::new(),
                status: ProjectStatus::Active,
                usage: ProjectUsage::default(),
                created_at: now,
                updated_at: now,
            })
            .await
            .unwrap();
    }
    for (tid, parent) in [
        (&t_root, None),
        (&t_child, Some(t_root.clone())),
        (&t_free, None),
    ] {
        repos
            .work()
            .create_ticket(&TicketRecord {
                id: tid.clone(),
                org_id: org_id.clone(),
                product_id: product_id.clone(),
                project_id: project_active.clone(),
                parent_ticket_id: parent,
                assigned_agent_id: None,
                linear_issue_id: None,
                title: format!("Ticket {tid}"),
                description: String::new(),
                workflow: TicketWorkflow::new(TicketStage::Ready).unwrap(),
                created_at: now,
                updated_at: now,
            })
            .await
            .unwrap();
    }

    // 1. Insert a completed historical run on t_root / antigravity_a / host_worker (must NOT block new runs).
    let archived_run = ExecutionRecord::from_persisted(
        ExecutionId::new("run_archived_1").unwrap(),
        org_id.clone(),
        project_active.clone(),
        t_root.clone(),
        vec![],
        antigravity_a.clone(),
        Some(host_worker.clone()),
        ExecutionOutcome::Completed,
        None,
        None,
        None,
    )
    .unwrap();
    repos
        .work()
        .insert_execution_run(&archived_run)
        .await
        .unwrap();

    // 2. Insert an active UnknownHold run on t_free / antigravity_a / host_worker.
    let active_hold = ExecutionRecord::from_persisted(
        ExecutionId::new("run_hold_1").unwrap(),
        org_id.clone(),
        project_active.clone(),
        t_free.clone(),
        vec![],
        antigravity_a.clone(),
        Some(host_worker.clone()),
        ExecutionOutcome::UnknownHold,
        Some(StopScope::Ticket),
        Some("worker disconnected during cancel".into()),
        None,
    )
    .unwrap();
    repos
        .work()
        .insert_execution_run(&active_hold)
        .await
        .unwrap();

    // 2b. update_agent_host rejects mutating host_id while an agent owns an active/held run
    //     so startup rehydration cannot be poisoned with AgentHostMismatch.
    let new_host = HostId::new("host_worker_relocated").unwrap();
    assert!(matches!(
        repos
            .roster()
            .update_agent_host(&org_id, &antigravity_a, Some(&new_host))
            .await,
        Err(DbError::Conflict(_))
    ));

    // 3. A distinct agent bound to the same optional host_id CAN run concurrently on another ticket
    //    (migration 0006 dropped the legacy shared-host unique index).
    let concurrent_host_run = ExecutionRecord::from_persisted(
        ExecutionId::new("run_concurrent_host").unwrap(),
        org_id.clone(),
        project_active.clone(),
        t_root.clone(),
        vec![],
        antigravity_b.clone(),
        Some(host_worker.clone()),
        ExecutionOutcome::Running,
        None,
        None,
        None,
    )
    .unwrap();
    repos
        .work()
        .insert_execution_run(&concurrent_host_run)
        .await
        .unwrap();
    let concurrent_host_done = ExecutionRecord::from_persisted(
        concurrent_host_run.execution_id().clone(),
        org_id.clone(),
        project_active.clone(),
        t_root.clone(),
        vec![],
        antigravity_b.clone(),
        Some(host_worker.clone()),
        ExecutionOutcome::Completed,
        None,
        None,
        None,
    )
    .unwrap();
    assert!(
        repos
            .work()
            .update_execution_run(&concurrent_host_done)
            .await
            .unwrap()
    );

    // 4. Partial unique index rejects a second active run on the SAME ticket (codex_1 on t_free).
    let conflict_ticket = ExecutionRecord::from_persisted(
        ExecutionId::new("run_conflict_ticket").unwrap(),
        org_id.clone(),
        project_active.clone(),
        t_free.clone(),
        vec![],
        codex_1.clone(),
        None,
        ExecutionOutcome::Running,
        None,
        None,
        None,
    )
    .unwrap();
    assert!(matches!(
        repos.work().insert_execution_run(&conflict_ticket).await,
        Err(DbError::ActiveExecutionConflict { constraint })
            if constraint == "idx_execution_runs_active_ticket"
    ));

    // 4a. Partial unique index rejects a second active run on the SAME agent (codex_1 on t_root and t_child).
    let codex_run_root = ExecutionRecord::from_persisted(
        ExecutionId::new("run_codex_root").unwrap(),
        org_id.clone(),
        project_active.clone(),
        t_root.clone(),
        vec![],
        codex_1.clone(),
        None,
        ExecutionOutcome::Running,
        None,
        None,
        None,
    )
    .unwrap();
    repos
        .work()
        .insert_execution_run(&codex_run_root)
        .await
        .unwrap();
    let conflict_agent = ExecutionRecord::from_persisted(
        ExecutionId::new("run_conflict_agent").unwrap(),
        org_id.clone(),
        project_active.clone(),
        t_child.clone(),
        vec![t_root.clone()],
        codex_1.clone(),
        None,
        ExecutionOutcome::Running,
        None,
        None,
        None,
    )
    .unwrap();
    assert!(matches!(
        repos.work().insert_execution_run(&conflict_agent).await,
        Err(DbError::ActiveExecutionConflict { constraint })
            if constraint == "idx_execution_runs_active_agent"
    ));

    // 4a2. insert_execution_run enforces exact agent host match and active agent status.
    let agent_wrong_host = ExecutionRecord::from_persisted(
        ExecutionId::new("run_agent_wrong_host").unwrap(),
        org_id.clone(),
        project_active.clone(),
        t_child.clone(),
        vec![t_root.clone()],
        antigravity_b.clone(),
        Some(HostId::new("host_other").unwrap()),
        ExecutionOutcome::Running,
        None,
        None,
        None,
    )
    .unwrap();
    assert!(matches!(
        repos.work().insert_execution_run(&agent_wrong_host).await,
        Err(DbError::Execution(
            dispatch_core::ExecutionError::AgentHostMismatch { .. }
        ))
    ));
    // Pause antigravity_b -> Running insert must be rejected with AgentNotActive, then re-activate.
    assert!(
        repos
            .roster()
            .update_agent_status(&org_id, &antigravity_b, AgentStatus::Paused)
            .await
            .unwrap()
    );
    let paused_agent_run = ExecutionRecord::from_persisted(
        ExecutionId::new("run_paused_agent").unwrap(),
        org_id.clone(),
        project_active.clone(),
        t_child.clone(),
        vec![t_root.clone()],
        antigravity_b.clone(),
        Some(host_worker.clone()),
        ExecutionOutcome::Running,
        None,
        None,
        None,
    )
    .unwrap();
    assert!(matches!(
        repos.work().insert_execution_run(&paused_agent_run).await,
        Err(DbError::Execution(
            dispatch_core::ExecutionError::AgentNotActive { .. }
        ))
    ));
    assert!(
        repos
            .roster()
            .update_agent_status(&org_id, &antigravity_b, AgentStatus::Active)
            .await
            .unwrap()
    );

    // Finish codex_run_root before remaining checks so codex_1 is free.
    let codex_root_completed = ExecutionRecord::from_persisted(
        codex_run_root.execution_id().clone(),
        org_id.clone(),
        project_active.clone(),
        t_root.clone(),
        vec![],
        codex_1.clone(),
        None,
        ExecutionOutcome::Completed,
        None,
        None,
        None,
    )
    .unwrap();
    assert!(
        repos
            .work()
            .update_execution_run(&codex_root_completed)
            .await
            .unwrap()
    );

    // 4b. Composite FK rejects an execution binding a ticket to a mismatched project in the same org.
    let wrong_project_run = ExecutionRecord::from_persisted(
        ExecutionId::new("run_wrong_project").unwrap(),
        org_id.clone(),
        project_stopped.clone(),
        t_root.clone(),
        vec![],
        codex_1.clone(),
        None,
        ExecutionOutcome::Running,
        None,
        None,
        None,
    )
    .unwrap();
    assert!(matches!(
        repos.work().insert_execution_run(&wrong_project_run).await,
        Err(DbError::Conflict(_))
    ));

    // 4b2. insert_execution_run rejects truncated ancestor_ticket_ids for nested child ticket
    // and extra ancestors on a root ticket, while accepting the exact persisted parent chain.
    let truncated_child_run = ExecutionRecord::from_persisted(
        ExecutionId::new("run_truncated_child").unwrap(),
        org_id.clone(),
        project_active.clone(),
        t_child.clone(),
        vec![],
        codex_1.clone(),
        None,
        ExecutionOutcome::Running,
        None,
        None,
        None,
    )
    .unwrap();
    assert!(matches!(
        repos
            .work()
            .insert_execution_run(&truncated_child_run)
            .await,
        Err(DbError::Conflict(_))
    ));

    let extra_ancestor_root_run = ExecutionRecord::from_persisted(
        ExecutionId::new("run_extra_ancestor").unwrap(),
        org_id.clone(),
        project_active.clone(),
        t_root.clone(),
        vec![t_free.clone()],
        codex_1.clone(),
        None,
        ExecutionOutcome::Completed,
        None,
        None,
        None,
    )
    .unwrap();
    assert!(matches!(
        repos
            .work()
            .insert_execution_run(&extra_ancestor_root_run)
            .await,
        Err(DbError::Conflict(_))
    ));

    let valid_child_run = ExecutionRecord::from_persisted(
        ExecutionId::new("run_child_completed").unwrap(),
        org_id.clone(),
        project_active.clone(),
        t_child.clone(),
        vec![t_root.clone()],
        codex_1.clone(),
        None,
        ExecutionOutcome::Completed,
        None,
        None,
        None,
    )
    .unwrap();
    repos
        .work()
        .insert_execution_run(&valid_child_run)
        .await
        .unwrap();

    // 4c. Stale Completed write derived from an old Running snapshot cannot overwrite UnknownHold.
    let stale_complete = ExecutionRecord::from_persisted(
        active_hold.execution_id().clone(),
        org_id.clone(),
        project_active.clone(),
        t_free.clone(),
        vec![],
        antigravity_a.clone(),
        Some(host_worker.clone()),
        ExecutionOutcome::Completed,
        None,
        None,
        None,
    )
    .unwrap();
    assert!(matches!(
        repos.work().update_execution_run(&stale_complete).await,
        Err(DbError::Execution(_))
    ));

    // 5. Start a live Running execution on t_child, then persist stop controls and verify
    //    transactional propagation (Running -> Cancelling) and fail-closed insert blocking.
    let running_child = ExecutionRecord::from_persisted(
        ExecutionId::new("run_child_live").unwrap(),
        org_id.clone(),
        project_active.clone(),
        t_child.clone(),
        vec![t_root.clone()],
        codex_1.clone(),
        None,
        ExecutionOutcome::Running,
        None,
        None,
        None,
    )
    .unwrap();
    repos
        .work()
        .insert_execution_run(&running_child)
        .await
        .unwrap();

    let affected_project_stop = repos
        .work()
        .set_project_stop(
            &org_id,
            &project_stopped,
            &StopControl::new(StopScope::Project, "halt stopped project").unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(affected_project_stop, 0);

    // Stopping parent ticket `t_root` transactionally transitions descendant `run_child_live`
    // from `Running` to `Cancelling` with `stop_requested = Ticket`.
    let affected_ticket_stop = repos
        .work()
        .set_ticket_stop(
            &org_id,
            &t_root,
            &StopControl::new(StopScope::Ticket, "halt root ticket").unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(affected_ticket_stop, 1);
    let stopped_child = repos
        .work()
        .get_execution_run(&org_id, running_child.execution_id())
        .await
        .unwrap()
        .expect("child execution exists");
    assert_eq!(stopped_child.outcome(), ExecutionOutcome::Cancelling);
    assert_eq!(stopped_child.stop_requested(), Some(StopScope::Ticket));

    // Confirm cancellation of `run_child_live` to release codex_1, then verify that new
    // `Running` inserts under stopped `t_root` (even via child `t_child`) fail closed.
    let cancelled_child = ExecutionRecord::from_persisted(
        running_child.execution_id().clone(),
        org_id.clone(),
        project_active.clone(),
        t_child.clone(),
        vec![t_root.clone()],
        codex_1.clone(),
        None,
        ExecutionOutcome::Cancelled,
        Some(StopScope::Ticket),
        None,
        None,
    )
    .unwrap();
    assert!(
        repos
            .work()
            .update_execution_run(&cancelled_child)
            .await
            .unwrap()
    );
    let blocked_child_run = ExecutionRecord::from_persisted(
        ExecutionId::new("run_blocked_by_parent_stop").unwrap(),
        org_id.clone(),
        project_active.clone(),
        t_child.clone(),
        vec![t_root.clone()],
        codex_1.clone(),
        None,
        ExecutionOutcome::Running,
        None,
        None,
        None,
    )
    .unwrap();
    assert!(matches!(
        repos.work().insert_execution_run(&blocked_child_run).await,
        Err(DbError::Execution(
            dispatch_core::ExecutionError::TicketStopped(tid)
        )) if tid == t_root
    ));

    // 6. Simulate server restart by rehydrating `ExecutionLocks` directly from PostgreSQL
    //    (both full history and active-only mode).
    let active_only_locks = repos.work().rehydrate_execution_locks(false).await.unwrap();
    assert_eq!(active_only_locks.executions().count(), 1);
    assert_eq!(active_only_locks.active_executions().len(), 1);
    assert!(active_only_locks.is_project_stopped(&project_stopped));
    assert!(active_only_locks.is_ticket_stopped(&t_root));
    assert!(active_only_locks.is_ticket_stopped(&t_child));

    let mut locks: ExecutionLocks = repos.work().rehydrate_execution_locks(true).await.unwrap();
    assert_eq!(locks.executions().count(), 6);
    assert_eq!(locks.active_executions().len(), 1);
    assert_eq!(
        locks.execution(valid_child_run.execution_id()),
        Some(&valid_child_run)
    );
    assert_eq!(
        locks.active_execution_for_agent(&antigravity_a),
        Some(active_hold.execution_id())
    );
    assert_eq!(
        locks.active_execution_for_ticket(&t_free),
        Some(active_hold.execution_id())
    );
    // Archived completed run on t_root did not lock t_root, while durable ticket stop on t_root
    // propagates to t_child via persisted `parent_ticket_id`.
    assert!(!locks.is_ticket_locked(&t_root));
    assert!(locks.is_project_stopped(&project_stopped));
    assert!(locks.is_ticket_stopped(&t_root));
    assert!(locks.is_ticket_stopped(&t_child));

    // Clearing project & ticket stops is org-scoped and removes active stop controls.
    let other_org = OrgId::new("org_exec_other").unwrap();
    assert!(
        !repos
            .work()
            .clear_project_stop(&other_org, &project_stopped)
            .await
            .unwrap()
    );
    assert!(
        !repos
            .work()
            .clear_ticket_stop(&other_org, &t_root)
            .await
            .unwrap()
    );
    assert!(
        repos
            .work()
            .clear_project_stop(&org_id, &project_stopped)
            .await
            .unwrap()
    );
    assert!(
        repos
            .work()
            .clear_ticket_stop(&org_id, &t_root)
            .await
            .unwrap()
    );
    assert!(
        !repos
            .work()
            .clear_ticket_stop(&org_id, &t_root)
            .await
            .unwrap()
    );
    let after_clear = repos.work().rehydrate_execution_locks(false).await.unwrap();
    assert!(!after_clear.is_project_stopped(&project_stopped));
    assert!(!after_clear.is_ticket_stopped(&t_root));
    assert!(!after_clear.is_ticket_stopped(&t_child));

    // Reconcile hold in domain state machine, persist update, and verify host/ticket/agent unlock.
    locks
        .reconcile_hold(
            active_hold.execution_id(),
            TerminalOutcome::Cancelled,
            "operator confirmed remote process exited",
        )
        .unwrap();
    let reconciled = locks.execution(active_hold.execution_id()).unwrap().clone();
    assert!(
        repos
            .work()
            .update_execution_run(&reconciled)
            .await
            .unwrap()
    );

    // Regressing an already-terminal execution back to Running is rejected fail-closed.
    let regress_running = ExecutionRecord::from_persisted(
        active_hold.execution_id().clone(),
        org_id.clone(),
        project_active.clone(),
        t_free.clone(),
        vec![],
        antigravity_a.clone(),
        Some(host_worker.clone()),
        ExecutionOutcome::Running,
        None,
        None,
        None,
    )
    .unwrap();
    assert!(matches!(
        repos.work().update_execution_run(&regress_running).await,
        Err(DbError::Execution(_))
    ));

    // Once `antigravity_a` has no active or held executions, updating its host_id succeeds cleanly.
    assert!(
        repos
            .roster()
            .update_agent_host(&org_id, &antigravity_a, Some(&new_host))
            .await
            .unwrap()
    );

    // Now a fresh active run on `t_free` (using `antigravity_b`) succeeds!
    let fresh_run = ExecutionRecord::from_persisted(
        ExecutionId::new("run_after_reconcile").unwrap(),
        org_id,
        project_active,
        t_free,
        vec![],
        antigravity_b,
        Some(host_worker),
        ExecutionOutcome::Running,
        None,
        None,
        None,
    )
    .unwrap();
    repos.work().insert_execution_run(&fresh_run).await.unwrap();

    db.cleanup().await;
}

#[tokio::test]
async fn review_gate_repository_persists_monotonic_head_generation_and_reviews() {
    let Some(db) = TestDb::setup().await else {
        return;
    };
    let repos = db.repos();

    let org_id = OrgId::new("org_rev").unwrap();
    let other_org = OrgId::new("org_rev_other").unwrap();
    repos
        .roster()
        .create_organization(
            &Organization::new(org_id.clone(), "Review Org", "review-org").unwrap(),
        )
        .await
        .unwrap();
    repos
        .roster()
        .create_organization(
            &Organization::new(other_org.clone(), "Other Review Org", "other-review-org").unwrap(),
        )
        .await
        .unwrap();

    let pr =
        PullRequestRef::new(RepoIdentifier::parse("example-org/dispatch").unwrap(), 42).unwrap();
    let sha1 = sha_fill('1');
    let sha2 = sha_fill('2');

    let gate = ReviewGate::new(
        pr.clone(),
        "pr-author",
        sha1.clone(),
        ReviewPolicy::new(1, true).unwrap(),
    )
    .unwrap();
    repos
        .review_gates()
        .create_gate(&org_id, None, &gate)
        .await
        .unwrap();

    // Cross-org reads and mutations on ReviewGateRepository fail closed.
    assert!(
        repos
            .review_gates()
            .get_gate(&other_org, &pr)
            .await
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        repos
            .review_gates()
            .advance_head(&other_org, &pr, sha2.clone())
            .await,
        Err(DbError::NotFound {
            entity: "review_gate",
            ..
        })
    ));

    // Approve on generation 0 (sha1) -> unlocks merge on sha1.
    let review_1 = ReviewRecord::new(
        ReviewId::new("rev_1").unwrap(),
        pr.clone(),
        "reviewer-a",
        sha1.clone(),
        ReviewVerdict::Approve,
        1,
        "LGTM on sha1",
    )
    .unwrap();
    let after_approve = repos
        .review_gates()
        .record_review(&org_id, &pr, review_1, None)
        .await
        .unwrap();
    assert!(matches!(
        after_approve.evaluate(),
        ReviewGateDecision::Unlocked {
            valid_approvals: 1,
            ..
        }
    ));

    // Advance head to sha2 (generation 1), then revert back to sha1 (generation 2).
    let (gen1, changed1) = repos
        .review_gates()
        .advance_head(&org_id, &pr, sha2.clone())
        .await
        .unwrap();
    assert!(changed1);
    assert_eq!(gen1.head_generation(), 1);

    let (gen2, changed2) = repos
        .review_gates()
        .advance_head(&org_id, &pr, sha1.clone())
        .await
        .unwrap();
    assert!(changed2);
    assert_eq!(gen2.head_generation(), 2);

    // Reload from Postgres: prior generation-0 approval on sha1 MUST remain stale after revert!
    let reloaded = repos
        .review_gates()
        .get_gate(&org_id, &pr)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reloaded.head_generation(), 2);
    assert_eq!(reloaded.head_history(), &[sha1.clone(), sha2, sha1.clone()]);
    assert!(matches!(
        reloaded.evaluate(),
        ReviewGateDecision::Locked { .. }
    ));

    // Fresh approval at generation 2 unlocks merge; self-review is still rejected.
    let self_review = ReviewRecord::new(
        ReviewId::new("rev_self").unwrap(),
        pr.clone(),
        "PR-AUTHOR",
        sha1.clone(),
        ReviewVerdict::Approve,
        1,
        "self approve",
    )
    .unwrap();
    assert!(matches!(
        repos
            .review_gates()
            .record_review(&org_id, &pr, self_review, None)
            .await,
        Err(DbError::ReviewGate(_))
    ));

    let review_2 = ReviewRecord::new(
        ReviewId::new("rev_2").unwrap(),
        pr.clone(),
        "reviewer-a",
        sha1.clone(),
        ReviewVerdict::Approve,
        2,
        "Re-approved after revert",
    )
    .unwrap();
    let unlocked = repos
        .review_gates()
        .record_review(&org_id, &pr, review_2, Some(2))
        .await
        .unwrap();
    assert!(matches!(
        unlocked.evaluate(),
        ReviewGateDecision::Unlocked {
            valid_approvals: 1,
            ..
        }
    ));

    // Dismissing the active approval persists and relocks the gate across reload.
    let (after_dismiss, dismissed_changed) = repos
        .review_gates()
        .dismiss_review(&org_id, &pr, &ReviewId::new("rev_2").unwrap())
        .await
        .unwrap();
    assert!(dismissed_changed);
    assert!(matches!(
        after_dismiss.evaluate(),
        ReviewGateDecision::Locked { .. }
    ));
    let reloaded_dismissed = repos
        .review_gates()
        .get_gate(&org_id, &pr)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        reloaded_dismissed.evaluate(),
        ReviewGateDecision::Locked { .. }
    ));
    assert!(
        reloaded_dismissed
            .reviews()
            .iter()
            .any(|r| r.review().id().as_str() == "rev_2" && r.is_dismissed())
    );

    // Empty head_history array must be rejected by DB CHECK constraint (cardinality check).
    let empty_history_res = sqlx::query(
        r#"
        INSERT INTO review_gates (
            repository, pr_number, org_id, author, head_sha, head_generation, head_history
        )
        VALUES ('example-org/dispatch', 999, $1, 'pr-author', $2, 0, ARRAY[]::TEXT[])
        "#,
    )
    .bind(org_id.as_str())
    .bind(sha1.as_str())
    .execute(&db.pool)
    .await;
    assert!(empty_history_res.is_err());

    db.cleanup().await;
}

#[tokio::test]
async fn postgres_session_and_worker_token_stores_persist_revoke_and_purge_out_of_band() {
    let Some(db) = TestDb::setup().await else {
        return;
    };
    let repos = db.repos();
    let sessions = repos.sessions();
    let worker_tokens = repos.worker_tokens();
    let now = Utc::now();

    // Seed org, team, and agent for worker token FK tests.
    let org_a = OrgId::new("org_auth_a").unwrap();
    let org_b = OrgId::new("org_auth_b").unwrap();
    let team_a = TeamId::new("team_auth_a").unwrap();
    let agent_a = AgentId::new("agent_auth_a").unwrap();

    repos
        .roster()
        .create_organization(&Organization::new(org_a.clone(), "Auth A", "auth-a").unwrap())
        .await
        .unwrap();
    repos
        .roster()
        .create_organization(&Organization::new(org_b.clone(), "Auth B", "auth-b").unwrap())
        .await
        .unwrap();
    repos
        .roster()
        .create_team(&Team::new(team_a.clone(), org_a.clone(), "Auth Team", "AUTH").unwrap())
        .await
        .unwrap();
    repos
        .roster()
        .create_agent(
            &Agent::new(
                agent_a.clone(),
                org_a.clone(),
                team_a,
                "Worker A",
                "worker",
                RuntimeKind::Codex,
            )
            .unwrap(),
        )
        .await
        .unwrap();

    // 1. Owner sessions: create, duplicate check, kind separation, revoke preserves audit row,
    //    out-of-band purge deletes only expired rows (`expires_at <= now`).
    let hash_active = [0x11u8; 32];
    let csrf_hash = [0x22u8; 32];
    let hash_expired = [0x33u8; 32];
    let hash_revoked_unexpired = [0x44u8; 32];

    let s_active = OwnerSession::new(
        "sess_active".into(),
        hash_active,
        SessionKind::WebCookie,
        "owner-sub".into(),
        Some("owner@example.test".into()),
        Some("Owner".into()),
        Some(csrf_hash),
        now,
        now + ChronoDuration::hours(12),
    );
    let s_expired = OwnerSession::new(
        "sess_expired".into(),
        hash_expired,
        SessionKind::NativeBearer,
        "owner-sub".into(),
        None,
        None,
        None,
        now - ChronoDuration::hours(2),
        now - ChronoDuration::seconds(1),
    );
    let s_revoked = OwnerSession::new(
        "sess_revoked".into(),
        hash_revoked_unexpired,
        SessionKind::NativeBearer,
        "owner-sub".into(),
        None,
        None,
        None,
        now,
        now + ChronoDuration::hours(6),
    );

    sessions.create(s_active.clone()).await.unwrap();
    assert_eq!(
        sessions.create(s_active).await,
        Err(AuthStoreError::DuplicateId)
    );
    sessions.create(s_expired).await.unwrap();
    sessions.create(s_revoked).await.unwrap();

    // Wrong kind returns None; matching kind returns session with CSRF hash preserved.
    assert!(
        sessions
            .find_by_token_hash(SessionKind::NativeBearer, &hash_active)
            .await
            .unwrap()
            .is_none()
    );
    let found_active = sessions
        .find_by_token_hash(SessionKind::WebCookie, &hash_active)
        .await
        .unwrap()
        .expect("active web session");
    assert_eq!(found_active.csrf_token_hash(), Some(&csrf_hash));

    // Revoking hides from token-hash lookup while keeping the audit record in find_by_id.
    assert!(sessions.revoke("sess_revoked", now).await.unwrap());
    assert!(!sessions.revoke("sess_revoked", now).await.unwrap());
    assert!(
        sessions
            .find_by_token_hash(SessionKind::NativeBearer, &hash_revoked_unexpired)
            .await
            .unwrap()
            .is_none()
    );
    let audit_revoked = sessions
        .find_by_id("sess_revoked")
        .await
        .unwrap()
        .expect("revoked session retained until expiry");
    assert!(audit_revoked.revoked_at.is_some());

    // Out-of-band purge deletes ONLY expired rows, preserving unexpired revoked audit record.
    assert_eq!(sessions.purge_expired(now).await.unwrap(), 1);
    assert!(sessions.find_by_id("sess_expired").await.unwrap().is_none());
    assert!(sessions.find_by_id("sess_revoked").await.unwrap().is_some());
    assert_eq!(
        sessions
            .revoke_all_for_subject("owner-sub", now)
            .await
            .unwrap(),
        1
    );

    // 2. Worker tokens: cross-org FK rejection maps to InvalidReference, duplicate insert maps to
    //    DuplicateId, lookup, revoke, revoke_for_agent, and out-of-band purge.
    let cross_org_token = WorkerTokenRecord::new(
        CredentialId::new("wtok_cross").unwrap(),
        [0x55u8; 32],
        org_b.clone(),
        agent_a.clone(),
        Some("invalid cross org".into()),
        now,
        now + ChronoDuration::hours(1),
    );
    assert_eq!(
        worker_tokens.insert(cross_org_token).await,
        Err(AuthStoreError::InvalidReference("agent"))
    );

    let tok_live_id = CredentialId::new("wtok_live").unwrap();
    let tok_live_hash = [0x66u8; 32];
    let tok_live_record = WorkerTokenRecord::new(
        tok_live_id.clone(),
        tok_live_hash,
        org_a.clone(),
        agent_a.clone(),
        Some("bridge".into()),
        now,
        now + ChronoDuration::hours(4),
    );
    let tok_expired_id = CredentialId::new("wtok_expired").unwrap();
    worker_tokens.insert(tok_live_record.clone()).await.unwrap();
    assert_eq!(
        worker_tokens.insert(tok_live_record).await,
        Err(AuthStoreError::DuplicateId)
    );
    worker_tokens
        .insert(WorkerTokenRecord::new(
            tok_expired_id.clone(),
            [0x77u8; 32],
            org_a.clone(),
            agent_a.clone(),
            None,
            now - ChronoDuration::hours(2),
            now - ChronoDuration::seconds(5),
        ))
        .await
        .unwrap();
    worker_tokens
        .insert(WorkerTokenRecord::new(
            CredentialId::new("wtok_bulk_1").unwrap(),
            [0x88u8; 32],
            org_a.clone(),
            agent_a.clone(),
            Some("bulk-1".into()),
            now,
            now + ChronoDuration::hours(4),
        ))
        .await
        .unwrap();
    worker_tokens
        .insert(WorkerTokenRecord::new(
            CredentialId::new("wtok_bulk_2").unwrap(),
            [0x99u8; 32],
            org_a.clone(),
            agent_a.clone(),
            Some("bulk-2".into()),
            now,
            now + ChronoDuration::hours(4),
        ))
        .await
        .unwrap();

    assert!(
        worker_tokens
            .find_by_token_hash(&tok_live_hash)
            .await
            .unwrap()
            .is_some()
    );
    // Monotonically extend active worker token expiry via GREATEST(expires_at, $2).
    let extended_exp = now + ChronoDuration::hours(8);
    assert!(
        worker_tokens
            .extend_expiry(&tok_live_id, extended_exp)
            .await
            .unwrap()
    );
    assert_eq!(
        worker_tokens
            .find_by_id(&tok_live_id)
            .await
            .unwrap()
            .unwrap()
            .expires_at
            .timestamp_micros(),
        extended_exp.timestamp_micros()
    );
    // An earlier timestamp must NEVER shorten `expires_at`.
    assert!(
        worker_tokens
            .extend_expiry(&tok_live_id, now + ChronoDuration::hours(1))
            .await
            .unwrap()
    );
    assert_eq!(
        worker_tokens
            .find_by_id(&tok_live_id)
            .await
            .unwrap()
            .unwrap()
            .expires_at
            .timestamp_micros(),
        extended_exp.timestamp_micros()
    );
    assert!(worker_tokens.revoke(&tok_live_id, now).await.unwrap());
    // Extending a revoked token MUST return false and NEVER revive or mutate it.
    assert!(
        !worker_tokens
            .extend_expiry(&tok_live_id, now + ChronoDuration::hours(12))
            .await
            .unwrap()
    );
    let revoked_after_extend = worker_tokens
        .find_by_id(&tok_live_id)
        .await
        .unwrap()
        .unwrap();
    assert!(revoked_after_extend.revoked_at.is_some());
    assert_eq!(
        revoked_after_extend.expires_at.timestamp_micros(),
        extended_exp.timestamp_micros()
    );
    assert!(
        worker_tokens
            .find_by_token_hash(&tok_live_hash)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(worker_tokens.purge_expired(now).await.unwrap(), 1);
    // Revoke remaining active tokens for agent_a via revoke_for_agent.
    assert_eq!(
        worker_tokens
            .revoke_for_agent(&org_a, &agent_a, now)
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        worker_tokens
            .revoke_for_agent(&org_a, &agent_a, now)
            .await
            .unwrap(),
        0
    );
    assert!(
        worker_tokens
            .find_by_id(&tok_expired_id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        worker_tokens
            .find_by_id(&tok_live_id)
            .await
            .unwrap()
            .unwrap()
            .revoked_at
            .is_some()
    );

    // 3. AuthService backed by Postgres stores rejects invalid-agent issuance with BadRequest
    //    and rejects expired owner sessions and expired worker tokens even before out-of-band purge.
    let config = Arc::new(ServerConfig::from_map(&Default::default()).unwrap());
    let state = AppState::with_postgres(config.clone(), db.pool.clone());
    assert!(matches!(
        state
            .auth
            .issue_worker_token(org_b, agent_a.clone(), Some("bad-org".into()), Some(3600))
            .await,
        Err(AuthError::BadRequest)
    ));

    let raw_expired_owner = format!("{NATIVE_OWNER_TOKEN_PREFIX}expired_owner_token_value");
    sessions
        .create(OwnerSession::new(
            "sess_expired_auth_service".into(),
            hash_native_owner_token(&raw_expired_owner),
            SessionKind::NativeBearer,
            "owner-sub".into(),
            None,
            None,
            None,
            now - ChronoDuration::hours(2),
            now - ChronoDuration::seconds(10),
        ))
        .await
        .unwrap();
    assert!(matches!(
        state
            .auth
            .authenticate_native_owner_token(&raw_expired_owner)
            .await,
        Err(AuthError::Unauthorized)
    ));

    let issued = state
        .auth
        .issue_worker_token(org_a, agent_a.clone(), Some("e2e".into()), Some(3600))
        .await
        .unwrap();
    // Advance clock past issued worker token expiry on a second AuthService sharing the same Postgres stores.
    let expired_clock = Arc::new(move || now + ChronoDuration::hours(2));
    let expired_auth_service = AuthService::new(
        config,
        Arc::new(sessions),
        Arc::new(worker_tokens),
        AuthPolicy::default(),
        expired_clock,
    );
    assert!(matches!(
        expired_auth_service
            .authenticate_worker_token(issued.bearer_token.expose())
            .await,
        Err(AuthError::Unauthorized)
    ));

    let app = build_router(state).unwrap();

    let resp = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/api/v1/worker/me")
                .header(
                    header::AUTHORIZATION,
                    format!("Bearer {}", issued.bearer_token.expose()),
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    let parsed: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(parsed["agent_id"], agent_a.as_str());

    db.cleanup().await;
}

#[tokio::test]
async fn postgres_linear_sync_store_rehydrates_durable_state_and_enforces_subtree_checks() {
    use dispatch_server::linear_sync::{
        BufferedOutboundMutation, PostgresSyncStore, SyncStore, TeamBindingRecord,
    };

    let Some(db) = TestDb::setup().await else {
        return;
    };
    let repos = db.repos();
    let roster = repos.roster();
    let policy_repo = repos.policy();
    let work = repos.work();
    let mappings = repos.linear_status_mappings();

    let org = OrgId::new("org_lin_sync").unwrap();
    let team = TeamId::new("team_lin_sync").unwrap();
    let product = ProductId::new("prod_lin_sync").unwrap();
    let project = ProjectId::new("project_lin_sync").unwrap();
    let agent_id = AgentId::new("agt_lin_sync").unwrap();
    let parent_id = TicketId::new("tkt_lin_parent").unwrap();
    let child_id = TicketId::new("tkt_lin_child").unwrap();

    roster
        .create_organization(&Organization::new(org.clone(), "Sync Org", "sync-org").unwrap())
        .await
        .unwrap();
    roster
        .create_team(&Team::new(team.clone(), org.clone(), "Sync Team", "SYNC").unwrap())
        .await
        .unwrap();
    let agent = Agent::new(
        agent_id.clone(),
        org.clone(),
        team.clone(),
        "Sync Agent",
        "engineer",
        RuntimeKind::Codex,
    )
    .unwrap();
    roster.create_agent(&agent).await.unwrap();

    let prod_policy = ProductPolicy::new(
        org.clone(),
        product.clone(),
        PolicyScope::new(vec![], vec![], vec![ActionType::ReadRepo]).unwrap(),
    );
    policy_repo
        .upsert_product(&sample_product(&org, &product))
        .await
        .unwrap();
    policy_repo
        .upsert_product_policy(&prod_policy)
        .await
        .unwrap();

    let now = Utc::now();
    work.create_project(&ProjectRecord {
        id: project.clone(),
        org_id: org.clone(),
        product_id: product.clone(),
        title: "Sync Project".into(),
        description: String::new(),
        status: ProjectStatus::Active,
        usage: ProjectUsage::default(),
        created_at: now,
        updated_at: now,
    })
    .await
    .unwrap();

    work.create_ticket(&TicketRecord {
        id: parent_id.clone(),
        org_id: org.clone(),
        product_id: product.clone(),
        project_id: project.clone(),
        parent_ticket_id: None,
        assigned_agent_id: Some(agent_id.clone()),
        linear_issue_id: Some("lin-pg-parent".into()),
        title: "Parent".into(),
        description: "Initial".into(),
        workflow: TicketWorkflow::new(TicketStage::Backlog).unwrap(),
        created_at: now,
        updated_at: now,
    })
    .await
    .unwrap();
    work.create_ticket(&TicketRecord {
        id: child_id.clone(),
        org_id: org.clone(),
        product_id: product.clone(),
        project_id: project.clone(),
        parent_ticket_id: Some(parent_id.clone()),
        assigned_agent_id: Some(agent_id.clone()),
        linear_issue_id: None,
        title: "Child".into(),
        description: String::new(),
        workflow: TicketWorkflow::new(TicketStage::InProgress).unwrap(),
        created_at: now,
        updated_at: now,
    })
    .await
    .unwrap();

    let sync_store = PostgresSyncStore::new(work.clone(), mappings);

    // 1. Atomic multi-step workflow transition (`Backlog -> Ready -> InProgress`) in 1 transaction.
    let steps = vec![
        TicketWorkflow::new(TicketStage::Ready).unwrap(),
        TicketWorkflow::new(TicketStage::InProgress).unwrap(),
    ];
    assert!(
        sync_store
            .apply_ticket_workflow_steps(&org, &parent_id, &steps)
            .await
            .unwrap()
    );
    assert_eq!(
        sync_store
            .get_ticket_by_linear_issue_id(&org, "lin-pg-parent")
            .await
            .unwrap()
            .unwrap()
            .workflow
            .stage(),
        TicketStage::InProgress
    );

    // 2. Active execution on child subtask is detected by parent's `has_active_execution`.
    assert!(
        !sync_store
            .has_active_execution(&org, &parent_id)
            .await
            .unwrap()
    );
    let exec = ExecutionRecord::from_persisted(
        ExecutionId::new("exec_lin_child").unwrap(),
        org.clone(),
        project.clone(),
        child_id.clone(),
        vec![parent_id.clone()],
        agent_id.clone(),
        None,
        ExecutionOutcome::Running,
        None,
        None,
        None,
    )
    .unwrap();
    work.insert_execution_run(&exec).await.unwrap();
    assert!(
        sync_store
            .has_active_execution(&org, &parent_id)
            .await
            .unwrap()
    );

    // 3. Durable team bindings, monotonic watermark, and coalescing outbox round-trip.
    sync_store
        .save_team_binding(&TeamBindingRecord {
            org_id: org.clone(),
            team_id: team.clone(),
            linear_team_id: "lin-team-pg".into(),
        })
        .await
        .unwrap();
    assert_eq!(sync_store.list_team_bindings().await.unwrap().len(), 1);

    let wm1 = chrono::DateTime::from_timestamp(now.timestamp(), 0).expect("valid timestamp");
    let wm2 = wm1 + chrono::Duration::seconds(15);
    sync_store.save_issue_watermark(wm2).await.unwrap();
    sync_store.save_issue_watermark(wm1).await.unwrap();
    assert_eq!(sync_store.load_issue_watermark().await.unwrap(), Some(wm2));

    let outbox_item = BufferedOutboundMutation {
        org_id: org.clone(),
        team_id: team.clone(),
        ticket_id: parent_id.clone(),
        linear_issue_id: "lin-pg-parent".into(),
        target_stage: TicketStage::InReview,
        target_linear_state_id: "st-review".into(),
        expected_prior_stage: Some(TicketStage::InProgress),
        had_active_execution: true,
        enqueued_at: wm1,
        coalesced_count: 0,
    };
    let mut step_review = work
        .get_ticket(&org, &parent_id)
        .await
        .unwrap()
        .unwrap()
        .workflow;
    step_review.transition_to(TicketStage::InReview).unwrap();
    assert!(
        sync_store
            .apply_ticket_workflow_steps_with_outbox(&org, &parent_id, &[step_review], &outbox_item)
            .await
            .unwrap()
    );
    assert_eq!(
        work.get_ticket(&org, &parent_id)
            .await
            .unwrap()
            .unwrap()
            .workflow
            .stage(),
        TicketStage::InReview
    );
    assert_eq!(sync_store.list_outage_mutations().await.unwrap().len(), 1);

    // Enqueue a second ticket's outbox row, then coalesce a second transition onto `parent_id`
    // and assert `ON CONFLICT` preserves `expected_prior_stage`, ORs `had_active_execution`,
    // increments `coalesced_count`, and preserves original `ORDER BY seq ASC` ordering.
    let child_outbox_item = BufferedOutboundMutation {
        org_id: org.clone(),
        team_id: team.clone(),
        ticket_id: child_id.clone(),
        linear_issue_id: "lin-pg-child".into(),
        target_stage: TicketStage::InReview,
        target_linear_state_id: "st-review".into(),
        expected_prior_stage: Some(TicketStage::InProgress),
        had_active_execution: false,
        enqueued_at: wm2,
        coalesced_count: 0,
    };
    let mut child_review = work
        .get_ticket(&org, &child_id)
        .await
        .unwrap()
        .unwrap()
        .workflow;
    child_review.transition_to(TicketStage::InReview).unwrap();
    assert!(
        sync_store
            .apply_ticket_workflow_steps_with_outbox(
                &org,
                &child_id,
                &[child_review],
                &child_outbox_item
            )
            .await
            .unwrap()
    );

    let coalesced_parent_item = BufferedOutboundMutation {
        org_id: org.clone(),
        team_id: team.clone(),
        ticket_id: parent_id.clone(),
        linear_issue_id: "lin-pg-parent".into(),
        target_stage: TicketStage::InProgress,
        target_linear_state_id: "st-in-progress".into(),
        expected_prior_stage: Some(TicketStage::InReview),
        had_active_execution: false,
        enqueued_at: wm2,
        coalesced_count: 0,
    };
    let mut parent_back_to_ip = work
        .get_ticket(&org, &parent_id)
        .await
        .unwrap()
        .unwrap()
        .workflow;
    parent_back_to_ip
        .transition_to(TicketStage::InProgress)
        .unwrap();
    assert!(
        sync_store
            .apply_ticket_workflow_steps_with_outbox(
                &org,
                &parent_id,
                &[parent_back_to_ip],
                &coalesced_parent_item
            )
            .await
            .unwrap()
    );

    let queued = sync_store.list_outage_mutations().await.unwrap();
    assert_eq!(queued.len(), 2);
    assert_eq!(queued[0].ticket_id, parent_id);
    assert_eq!(queued[1].ticket_id, child_id);
    assert_eq!(queued[0].target_stage, TicketStage::InProgress);
    assert_eq!(queued[0].target_linear_state_id, "st-in-progress");
    assert_eq!(
        queued[0].expected_prior_stage,
        Some(TicketStage::InProgress)
    );
    assert!(queued[0].had_active_execution);
    assert_eq!(queued[0].coalesced_count, 1);

    sync_store
        .delete_outage_mutation(&org, &parent_id)
        .await
        .unwrap();
    sync_store
        .delete_outage_mutation(&org, &child_id)
        .await
        .unwrap();
    assert!(sync_store.list_outage_mutations().await.unwrap().is_empty());

    // 4. Atomic `save_team_enrollment`: binding conflict on `UNIQUE (linear_team_id)` MUST roll
    //    back both `linear_team_status_mappings` AND `linear_team_bindings` for the second team.
    let team_b = TeamId::new("team_lin_sync_b").unwrap();
    roster
        .create_team(&Team::new(team_b.clone(), org.clone(), "Sync Team B", "SYNCB").unwrap())
        .await
        .unwrap();
    let conflicting_mappings = vec![LinearTeamStatusMapping {
        org_id: org.clone(),
        team_id: team_b.clone(),
        stage: TicketStage::Ready,
        linear_state_id: "st-ready-b".into(),
        linear_state_name: "Ready".into(),
        linear_state_type: "unstarted".into(),
    }];
    let conflict_err = sync_store
        .save_team_enrollment(
            &TeamBindingRecord {
                org_id: org.clone(),
                team_id: team_b.clone(),
                linear_team_id: "lin-team-pg".into(),
            },
            &conflicting_mappings,
        )
        .await
        .expect_err("duplicate linear_team_id must fail with Conflict");
    assert!(matches!(conflict_err, DbError::Conflict(_)));
    assert!(
        sync_store
            .list_team_mappings(&org, &team_b)
            .await
            .unwrap()
            .is_empty(),
        "failed save_team_enrollment must roll back team mappings atomically"
    );
    assert_eq!(sync_store.list_team_bindings().await.unwrap().len(), 1);

    db.cleanup().await;
}

#[tokio::test]
async fn linear_agent_identities_store_enforces_constraints_org_isolation_and_cascade_delete() {
    use dispatch_server::linear_identities::{
        AgentIdentityEligibility, LinearIdentityError, LinearIdentityRegistry, LinearIdentityStore,
        PostgresLinearIdentityStore, RegisterLinearAgentIdentityRequest,
    };

    let Some(db) = TestDb::setup().await else {
        return;
    };
    let roster = db.repos().roster();
    let store = Arc::new(PostgresLinearIdentityStore::new(db.pool.clone()));
    let registry = LinearIdentityRegistry::new(store.clone());

    let org_a = OrgId::new("org_id_alpha").unwrap();
    let org_b = OrgId::new("org_id_beta").unwrap();
    let team_a = TeamId::new("team_id_alpha").unwrap();
    let team_b = TeamId::new("team_id_beta").unwrap();
    let agent_a1 = AgentId::new("agent_id_a1").unwrap();
    let agent_a2 = AgentId::new("agent_id_a2").unwrap();
    let agent_b1 = AgentId::new("agent_id_b1").unwrap();
    let agent_missing = AgentId::new("agent_id_missing").unwrap();

    roster
        .create_organization(&Organization::new(org_a.clone(), "Alpha Org", "id-alpha").unwrap())
        .await
        .unwrap();
    roster
        .create_organization(&Organization::new(org_b.clone(), "Beta Org", "id-beta").unwrap())
        .await
        .unwrap();
    roster
        .create_team(&Team::new(team_a.clone(), org_a.clone(), "Core", "COR").unwrap())
        .await
        .unwrap();
    roster
        .create_team(&Team::new(team_b.clone(), org_b.clone(), "Ops", "OPS").unwrap())
        .await
        .unwrap();

    for (agent_id, org_id, team_id, name) in [
        (&agent_a1, &org_a, &team_a, "Planner"),
        (&agent_a2, &org_a, &team_a, "Builder"),
        (&agent_b1, &org_b, &team_b, "Beta Planner"),
    ] {
        roster
            .create_agent(
                &Agent::new(
                    agent_id.clone(),
                    org_id.clone(),
                    team_id.clone(),
                    name,
                    "engineer",
                    RuntimeKind::Codex,
                )
                .unwrap(),
            )
            .await
            .unwrap();
    }

    // 1. Internal reviewer seat fails closed before touching Postgres.
    let reviewer_err = registry
        .register(RegisterLinearAgentIdentityRequest {
            org_id: org_a.clone(),
            agent_id: agent_a1.clone(),
            eligibility: AgentIdentityEligibility::internal_reviewer(),
            linear_app_id: "app-rev".into(),
            linear_actor_id: "actor-rev".into(),
            oauth_client_id: "client-rev".into(),
            mention_handle: "reviewer".into(),
            oauth_scopes: vec!["read".into()],
            enabled: true,
        })
        .await
        .expect_err("internal reviewer seat must fail");
    assert!(matches!(
        reviewer_err,
        LinearIdentityError::InternalReviewerSeatNotAllowed { .. }
    ));

    // 2. Non-existent or cross-org agent fails with `AgentNotFound`.
    let missing_err = registry
        .register(RegisterLinearAgentIdentityRequest {
            org_id: org_a.clone(),
            agent_id: agent_missing,
            eligibility: AgentIdentityEligibility::addressable(),
            linear_app_id: "app-miss".into(),
            linear_actor_id: "actor-miss".into(),
            oauth_client_id: "client-miss".into(),
            mention_handle: "missing".into(),
            oauth_scopes: vec!["read".into()],
            enabled: true,
        })
        .await
        .expect_err("unknown agent must fail");
    assert!(matches!(
        missing_err,
        LinearIdentityError::AgentNotFound { .. }
    ));

    let cross_org_err = registry
        .register(RegisterLinearAgentIdentityRequest {
            org_id: org_a.clone(),
            agent_id: agent_b1.clone(),
            eligibility: AgentIdentityEligibility::addressable(),
            linear_app_id: "app-cross".into(),
            linear_actor_id: "actor-cross".into(),
            oauth_client_id: "client-cross".into(),
            mention_handle: "cross".into(),
            oauth_scopes: vec!["read".into()],
            enabled: true,
        })
        .await
        .expect_err("cross-org agent must fail");
    assert!(matches!(
        cross_org_err,
        LinearIdentityError::AgentNotFound { .. }
    ));

    // 3. Register addressable agent A1 and verify CRUD & case-insensitive handle lookup.
    let created_a1 = registry
        .register(RegisterLinearAgentIdentityRequest {
            org_id: org_a.clone(),
            agent_id: agent_a1.clone(),
            eligibility: AgentIdentityEligibility::addressable(),
            linear_app_id: "lin-app-a1".into(),
            linear_actor_id: "lin-actor-shared".into(),
            oauth_client_id: "oauth-client-a1".into(),
            mention_handle: "@Planner".into(),
            oauth_scopes: vec!["write".into(), "read".into()],
            enabled: true,
        })
        .await
        .expect("register agent A1");
    assert_eq!(created_a1.mention_handle, "planner");
    assert_eq!(created_a1.oauth_scopes, vec!["read", "write"]);

    assert_eq!(
        store.get_by_agent(&org_a, &agent_a1).await.unwrap(),
        Some(created_a1.clone())
    );
    assert_eq!(
        store
            .get_by_actor(&org_a, "lin-actor-shared")
            .await
            .unwrap(),
        Some(created_a1.clone())
    );
    assert_eq!(
        store
            .get_by_mention_handle(&org_a, "PLANNER")
            .await
            .unwrap(),
        Some(created_a1.clone())
    );

    // 4. Same-org `UNIQUE (org_id, linear_actor_id)` and case-insensitive `mention_handle` constraints.
    let dup_actor_err = registry
        .register(RegisterLinearAgentIdentityRequest {
            org_id: org_a.clone(),
            agent_id: agent_a2.clone(),
            eligibility: AgentIdentityEligibility::addressable(),
            linear_app_id: "lin-app-a2".into(),
            linear_actor_id: "lin-actor-shared".into(),
            oauth_client_id: "oauth-client-a2".into(),
            mention_handle: "builder".into(),
            oauth_scopes: vec!["read".into()],
            enabled: true,
        })
        .await
        .expect_err("duplicate actor in same org must conflict");
    assert!(matches!(dup_actor_err, LinearIdentityError::Conflict(_)));

    let dup_handle_err = registry
        .register(RegisterLinearAgentIdentityRequest {
            org_id: org_a.clone(),
            agent_id: agent_a2.clone(),
            eligibility: AgentIdentityEligibility::addressable(),
            linear_app_id: "lin-app-a2".into(),
            linear_actor_id: "lin-actor-a2".into(),
            oauth_client_id: "oauth-client-a2".into(),
            mention_handle: "PlAnNeR".into(),
            oauth_scopes: vec!["read".into()],
            enabled: true,
        })
        .await
        .expect_err("case-insensitive duplicate mention handle in same org must conflict");
    assert!(matches!(dup_handle_err, LinearIdentityError::Conflict(_)));

    // 5. Cross-org isolation: org B can use the same actor ID and mention handle independently.
    let created_b1 = registry
        .register(RegisterLinearAgentIdentityRequest {
            org_id: org_b.clone(),
            agent_id: agent_b1.clone(),
            eligibility: AgentIdentityEligibility::addressable(),
            linear_app_id: "lin-app-b1".into(),
            linear_actor_id: "lin-actor-shared".into(),
            oauth_client_id: "oauth-client-b1".into(),
            mention_handle: "planner".into(),
            oauth_scopes: vec!["read".into()],
            enabled: true,
        })
        .await
        .expect("org B registration must succeed independently");
    assert_eq!(store.list_for_org(&org_a).await.unwrap().len(), 1);
    assert_eq!(store.list_for_org(&org_b).await.unwrap().len(), 1);
    assert_eq!(
        store
            .get_by_actor(&org_b, "lin-actor-shared")
            .await
            .unwrap(),
        Some(created_b1)
    );

    // 6. Toggle enabled flag and verify persistence.
    assert!(store.set_enabled(&org_a, &agent_a1, false).await.unwrap());
    assert!(
        !store
            .get_by_agent(&org_a, &agent_a1)
            .await
            .unwrap()
            .unwrap()
            .enabled
    );

    // 7. Deleting the agent row from `agents` cascades to `linear_agent_identities`.
    sqlx::query("DELETE FROM agents WHERE org_id = $1 AND id = $2")
        .bind(org_a.as_str())
        .bind(agent_a1.as_str())
        .execute(&db.pool)
        .await
        .unwrap();
    assert!(
        store
            .get_by_agent(&org_a, &agent_a1)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(store.list_for_org(&org_b).await.unwrap().len(), 1);

    db.cleanup().await;
}

#[tokio::test]
async fn postgres_worker_api_endpoints_persist_and_isolate_across_orgs() {
    let Some(db) = TestDb::setup().await else {
        return;
    };
    let repos = db.repos();

    // Seed Org A and Org B rosters, product policies, projects, scopes, tickets, and an active run.
    let org_a = OrgId::new("org_worker_a").unwrap();
    let org_b = OrgId::new("org_worker_b").unwrap();
    let team_a = TeamId::new("team_worker_a").unwrap();
    let team_b = TeamId::new("team_worker_b").unwrap();
    let prod_a = ProductId::new("prod_worker_a").unwrap();
    let project_a = ProjectId::new("project_worker_a").unwrap();
    let ticket_a = TicketId::new("ticket_worker_a").unwrap();
    let lead_a = AgentId::new("agent_worker_lead_a").unwrap();
    let worker_a = AgentId::new("agent_worker_eng_a").unwrap();
    let peer_a = AgentId::new("agent_worker_peer_a").unwrap();
    let agent_b = AgentId::new("agent_worker_eng_b").unwrap();
    let exec_a = ExecutionId::new("exec_worker_a").unwrap();

    repos
        .roster()
        .create_organization(
            &Organization::new(org_a.clone(), "Worker Org A", "worker-org-a").unwrap(),
        )
        .await
        .unwrap();
    repos
        .roster()
        .create_organization(
            &Organization::new(org_b.clone(), "Worker Org B", "worker-org-b").unwrap(),
        )
        .await
        .unwrap();
    repos
        .roster()
        .create_team(&Team::new(team_a.clone(), org_a.clone(), "Core A", "WKA").unwrap())
        .await
        .unwrap();
    repos
        .roster()
        .create_team(&Team::new(team_b.clone(), org_b.clone(), "Core B", "WKB").unwrap())
        .await
        .unwrap();

    let lead_agent = Agent::new(
        lead_a.clone(),
        org_a.clone(),
        team_a.clone(),
        "Lead A",
        "coordinator",
        RuntimeKind::Codex,
    )
    .unwrap()
    .with_permissions([ActionType::ReadRepo, ActionType::ManageTickets]);
    let worker_agent = Agent::new(
        worker_a.clone(),
        org_a.clone(),
        team_a.clone(),
        "Worker A",
        "engineer",
        RuntimeKind::Codex,
    )
    .unwrap()
    .with_manager(lead_a.clone())
    .unwrap()
    .with_permissions([
        ActionType::ReadRepo,
        ActionType::PushCode,
        ActionType::OpenPullRequest,
        ActionType::RunTests,
    ]);
    let peer_agent = Agent::new(
        peer_a.clone(),
        org_a.clone(),
        team_a.clone(),
        "Peer A",
        "reviewer",
        RuntimeKind::Codex,
    )
    .unwrap()
    .with_manager(lead_a.clone())
    .unwrap()
    .with_permissions([ActionType::ReadRepo, ActionType::RunTests]);
    let foreign_agent = Agent::new(
        agent_b.clone(),
        org_b.clone(),
        team_b.clone(),
        "Foreign B",
        "engineer",
        RuntimeKind::Codex,
    )
    .unwrap()
    .with_permissions([ActionType::ReadRepo]);

    repos.roster().create_agent(&lead_agent).await.unwrap();
    repos.roster().create_agent(&worker_agent).await.unwrap();
    repos.roster().create_agent(&peer_agent).await.unwrap();
    repos.roster().create_agent(&foreign_agent).await.unwrap();

    let repo = RepoIdentifier::parse("example-org/postgres-worker").unwrap();
    let scope = PolicyScope::new(
        [repo.clone()],
        [TargetEnvironment::development()],
        [
            ActionType::ReadRepo,
            ActionType::PushCode,
            ActionType::OpenPullRequest,
            ActionType::RunTests,
        ],
    )
    .unwrap();
    let policy = ProductPolicy::new(org_a.clone(), prod_a.clone(), scope.clone());
    repos
        .policy()
        .upsert_product(&sample_product(&org_a, &prod_a))
        .await
        .unwrap();
    repos.policy().upsert_product_policy(&policy).await.unwrap();

    let now = Utc::now();
    repos
        .work()
        .create_project(&ProjectRecord {
            id: project_a.clone(),
            org_id: org_a.clone(),
            product_id: prod_a.clone(),
            title: "Postgres Worker Project".into(),
            description: "End-to-end persistence verification".into(),
            status: ProjectStatus::Active,
            usage: ProjectUsage::default(),
            created_at: now,
            updated_at: now,
        })
        .await
        .unwrap();

    let project_scope = ProjectScope::derive(project_a.clone(), &policy, scope.clone()).unwrap();
    repos
        .policy()
        .upsert_project_scope(&project_scope)
        .await
        .unwrap();

    repos
        .work()
        .create_ticket(&TicketRecord {
            id: ticket_a.clone(),
            org_id: org_a.clone(),
            product_id: prod_a.clone(),
            project_id: project_a.clone(),
            parent_ticket_id: None,
            assigned_agent_id: Some(worker_a.clone()),
            linear_issue_id: None,
            title: "Postgres Worker Ticket".into(),
            description: "Backed by PostgresWorkerBackend".into(),
            workflow: TicketWorkflow::new_with_kind(TicketStage::InProgress, TicketKind::Code)
                .unwrap(),
            created_at: now,
            updated_at: now,
        })
        .await
        .unwrap();

    let subtask_scope = SubtaskScope::derive(ticket_a.clone(), &project_scope, scope).unwrap();
    repos
        .policy()
        .upsert_subtask_scope(&subtask_scope)
        .await
        .unwrap();

    let exec_record = ExecutionRecord::from_persisted(
        exec_a.clone(),
        org_a.clone(),
        project_a.clone(),
        ticket_a.clone(),
        Vec::new(),
        worker_a.clone(),
        None,
        ExecutionOutcome::Running,
        None,
        None,
        None,
    )
    .unwrap();
    repos
        .work()
        .insert_execution_run(&exec_record)
        .await
        .unwrap();

    let mut env = std::collections::HashMap::new();
    env.insert("OBJECT_STORE_BACKEND".into(), "memory".into());
    env.insert("OBJECT_STORE_PREFIX".into(), "pg-worker-test".into());
    let config = Arc::new(ServerConfig::from_map(&env).unwrap());
    let state = AppState::with_postgres(config, db.pool.clone());

    let worker_a_token = state
        .auth
        .issue_worker_token(org_a.clone(), worker_a.clone(), Some("pg-a".into()), None)
        .await
        .unwrap()
        .bearer_token
        .expose()
        .to_string();
    let agent_b_token = state
        .auth
        .issue_worker_token(org_b.clone(), agent_b.clone(), Some("pg-b".into()), None)
        .await
        .unwrap()
        .bearer_token
        .expose()
        .to_string();

    let app = build_router(state).unwrap();

    let send = |method: Method, uri: String, token: String, payload: Option<Value>| {
        let app = app.clone();
        async move {
            let mut req = Request::builder()
                .method(method)
                .uri(&uri)
                .header(header::AUTHORIZATION, format!("Bearer {token}"));
            let body = if let Some(json_body) = payload {
                req = req.header(header::CONTENT_TYPE, "application/json");
                Body::from(json_body.to_string())
            } else {
                Body::empty()
            };
            let resp = app.oneshot(req.body(body).unwrap()).await.unwrap();
            let status = resp.status();
            let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
            let val: Value = serde_json::from_slice(&bytes).unwrap();
            (status, val)
        }
    };

    // Cross-org isolation: Org B worker cannot view Org A ticket.
    let (status, _) = send(
        Method::GET,
        format!("/api/v1/worker/tasks/{ticket_a}/context"),
        agent_b_token,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // 1. Context
    let (status, ctx) = send(
        Method::GET,
        format!("/api/v1/worker/tasks/{ticket_a}/context"),
        worker_a_token.clone(),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(ctx["active_execution_id"], exec_a.as_str());

    // 2. Progress persists project active_secs in PostgreSQL.
    let (status, prog) = send(
        Method::POST,
        format!("/api/v1/worker/tasks/{ticket_a}/progress"),
        worker_a_token.clone(),
        Some(json!({"note": "PG heartbeat", "elapsed_secs_delta": 90})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(prog["project_usage"]["active_secs"], 90);
    assert_eq!(
        repos
            .work()
            .get_project(&org_a, &project_a)
            .await
            .unwrap()
            .unwrap()
            .usage
            .active_secs,
        90
    );

    // 3. Questions persist in `decision_cards` and `pending_questions`.
    let (status, q_resp) = send(
        Method::POST,
        format!("/api/v1/worker/tasks/{ticket_a}/questions"),
        worker_a_token.clone(),
        Some(json!({"question": "Confirm schema freeze?", "options": ["Yes", "No"]})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let q_id = q_resp["question_id"].as_str().unwrap();
    assert!(
        repos
            .decisions()
            .get_pending_question(&org_a, q_id)
            .await
            .unwrap()
            .is_some()
    );

    // 4. Consultations validate Postgres OrgRoster and persist consultation record.
    let (status, c_resp) = send(
        Method::POST,
        format!("/api/v1/worker/tasks/{ticket_a}/consultations"),
        worker_a_token.clone(),
        Some(json!({
            "target_agent_id": peer_a.as_str(),
            "topic": "PG Review",
            "prompt": "Check SQL locks.",
            "required_actions": ["read_repo"]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(c_resp["target_agent_id"], peer_a.as_str());

    // 5. Child ticket + attenuated `subtask_scopes` persist in PostgreSQL.
    let (status, child_resp) = send(
        Method::POST,
        format!("/api/v1/worker/tasks/{ticket_a}/child-tickets"),
        worker_a_token.clone(),
        Some(json!({
            "title": "PG Child Ticket",
            "scope": {
                "repositories": ["example-org/postgres-worker"],
                "environments": [{"name": "development", "tier": "development"}],
                "actions": ["read_repo"]
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let child_id = TicketId::new(child_resp["ticket"]["id"].as_str().unwrap()).unwrap();
    assert!(
        repos
            .work()
            .get_ticket(&org_a, &child_id)
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        repos
            .policy()
            .get_subtask_scope(&org_a, &child_id)
            .await
            .unwrap()
            .is_some()
    );

    // 5b. Concurrent project scope narrowing TOCTOU guard in PostgresWorkerBackend:
    //     Attempting to materialize a stale wider parent SubtaskScope after ProjectScope was
    //     narrowed fails closed with ScopeViolation and rolls back the child ticket atomically.
    {
        use dispatch_server::worker::{PostgresWorkerBackend, WorkerBackend, WorkerError};

        let pg_worker_backend = PostgresWorkerBackend::new(repos.clone());
        let race_project_id = ProjectId::new("project_pg_race").unwrap();
        let race_parent_id = TicketId::new("tkt_pg_race_parent").unwrap();
        let race_child_id = TicketId::new("tkt_pg_race_child").unwrap();
        repos
            .work()
            .create_project(&ProjectRecord {
                id: race_project_id.clone(),
                org_id: org_a.clone(),
                product_id: prod_a.clone(),
                title: "PG race project".into(),
                description: String::new(),
                status: ProjectStatus::Active,
                usage: ProjectUsage::default(),
                created_at: now,
                updated_at: now,
            })
            .await
            .unwrap();
        repos
            .work()
            .create_ticket(&TicketRecord {
                id: race_parent_id.clone(),
                org_id: org_a.clone(),
                product_id: prod_a.clone(),
                project_id: race_project_id.clone(),
                parent_ticket_id: None,
                assigned_agent_id: Some(worker_a.clone()),
                linear_issue_id: None,
                title: "PG race parent".into(),
                description: String::new(),
                workflow: TicketWorkflow::new_with_kind(TicketStage::InProgress, TicketKind::Code)
                    .unwrap(),
                created_at: now,
                updated_at: now,
            })
            .await
            .unwrap();

        let wide_project_scope =
            ProjectScope::derive(race_project_id.clone(), &policy, policy.scope.clone()).unwrap();
        let narrow_policy_scope = PolicyScope::new(
            [repo.clone()],
            [TargetEnvironment::development()],
            [ActionType::ReadRepo],
        )
        .unwrap();
        let narrowed_project_scope = ProjectScope::derive(
            race_project_id.clone(),
            &policy,
            narrow_policy_scope.clone(),
        )
        .unwrap();
        repos
            .policy()
            .upsert_project_scope(&narrowed_project_scope)
            .await
            .unwrap();

        let stale_parent_scope = SubtaskScope::derive(
            race_parent_id.clone(),
            &wide_project_scope,
            wide_project_scope.scope().clone(),
        )
        .unwrap();
        let child_scope = stale_parent_scope
            .narrow_child(race_child_id.clone(), narrow_policy_scope)
            .unwrap();
        let race_child = TicketRecord {
            id: race_child_id.clone(),
            org_id: org_a.clone(),
            product_id: prod_a.clone(),
            project_id: race_project_id.clone(),
            parent_ticket_id: Some(race_parent_id.clone()),
            assigned_agent_id: Some(worker_a.clone()),
            linear_issue_id: None,
            title: "PG race child".into(),
            description: String::new(),
            workflow: TicketWorkflow::new_with_kind(TicketStage::Backlog, TicketKind::Code)
                .unwrap(),
            created_at: now,
            updated_at: now,
        };

        let err = pg_worker_backend
            .create_child_ticket(&race_child, Some(&stale_parent_scope), Some(&child_scope))
            .await
            .expect_err("stale parent scope wider than locked project_scopes row must fail closed");
        assert!(matches!(err, WorkerError::ScopeViolation(_)));
        assert!(
            repos
                .work()
                .get_ticket(&org_a, &race_child_id)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            repos
                .policy()
                .get_subtask_scope(&org_a, &race_parent_id)
                .await
                .unwrap()
                .is_none()
        );

        // 5c. DB-backed reported_elapsed cache pruning reclaims completed executions without
        //     evicting live active executions.
        use dispatch_server::worker::WorkerProgressEntry;

        let done_exec_id = ExecutionId::new("exe_pg_done_prune").unwrap();
        let done_exec = ExecutionRecord::from_persisted(
            done_exec_id.clone(),
            org_a.clone(),
            race_project_id.clone(),
            race_parent_id.clone(),
            Vec::new(),
            peer_a.clone(),
            None,
            ExecutionOutcome::Running,
            None,
            None,
            None,
        )
        .unwrap();
        repos.work().insert_execution_run(&done_exec).await.unwrap();
        let first_usage = pg_worker_backend
            .record_progress(
                &org_a,
                &project_a,
                WorkerProgressEntry {
                    ticket_id: ticket_a.clone(),
                    execution_id: Some(exec_a.clone()),
                    agent_id: worker_a.clone(),
                    note: "active run progress".into(),
                    elapsed_secs_delta: 45,
                    percent_complete: Some(25),
                    idempotency_key: Some("pg-hb-1".into()),
                    recorded_at: now,
                },
            )
            .await
            .unwrap();
        // Replaying the same (org_id, execution_id, idempotency_key) must not double-count
        // `projects.active_secs` or `reported_elapsed_secs`.
        let replay_usage = pg_worker_backend
            .record_progress(
                &org_a,
                &project_a,
                WorkerProgressEntry {
                    ticket_id: ticket_a.clone(),
                    execution_id: Some(exec_a.clone()),
                    agent_id: worker_a.clone(),
                    note: "active run progress retry".into(),
                    elapsed_secs_delta: 45,
                    percent_complete: Some(25),
                    idempotency_key: Some("pg-hb-1".into()),
                    recorded_at: now,
                },
            )
            .await
            .unwrap();
        assert_eq!(replay_usage.active_secs, first_usage.active_secs);
        let done_usage = pg_worker_backend
            .record_progress(
                &org_a,
                &race_project_id,
                WorkerProgressEntry {
                    ticket_id: race_parent_id.clone(),
                    execution_id: Some(done_exec_id.clone()),
                    agent_id: peer_a.clone(),
                    note: "run about to complete".into(),
                    elapsed_secs_delta: 30,
                    percent_complete: Some(100),
                    idempotency_key: Some("pg-done-hb-1".into()),
                    recorded_at: now,
                },
            )
            .await
            .unwrap();

        // Transition `done_exec` to Completed out-of-band (normal completion path).
        let completed_exec = ExecutionRecord::from_persisted(
            done_exec_id.clone(),
            org_a.clone(),
            race_project_id.clone(),
            race_parent_id.clone(),
            Vec::new(),
            peer_a.clone(),
            None,
            ExecutionOutcome::Completed,
            None,
            None,
            None,
        )
        .unwrap();
        assert!(
            repos
                .work()
                .update_execution_run(&completed_exec)
                .await
                .unwrap()
        );

        let pruned = pg_worker_backend
            .prune_completed_reported_elapsed()
            .await
            .unwrap();
        assert_eq!(pruned, 1);

        let active_snap = pg_worker_backend
            .get_active_execution_for_ticket(&org_a, &ticket_a)
            .await
            .unwrap()
            .expect("live execution still active");
        assert_eq!(active_snap.reported_elapsed_secs, 45);

        // Retrying the same idempotency_key AFTER execution completion and ReportedElapsedCache
        // pruning (Some(done_exec_id) -> None) still deduplicates without double-counting.
        let post_completion_replay = pg_worker_backend
            .record_progress(
                &org_a,
                &race_project_id,
                WorkerProgressEntry {
                    ticket_id: race_parent_id.clone(),
                    execution_id: None,
                    agent_id: peer_a.clone(),
                    note: "retry after execution completed".into(),
                    elapsed_secs_delta: 30,
                    percent_complete: Some(100),
                    idempotency_key: Some("pg-done-hb-1".into()),
                    recorded_at: now,
                },
            )
            .await
            .unwrap();
        assert_eq!(post_completion_replay.active_secs, done_usage.active_secs);

        // 5d. Cancellation safety: aborting an in-flight `record_progress` future blocked on
        //     `projects` releases `InFlight` via RAII Drop so a retry applies the delta cleanly.
        let mut lock_tx = db.pool.begin().await.unwrap();
        sqlx::query("SELECT id FROM projects WHERE org_id = $1 AND id = $2 FOR UPDATE")
            .bind(org_a.as_str())
            .bind(race_project_id.as_str())
            .fetch_one(&mut *lock_tx)
            .await
            .unwrap();

        let cancel_backend = pg_worker_backend.clone();
        let cancel_org = org_a.clone();
        let cancel_project = race_project_id.clone();
        let cancel_ticket = race_parent_id.clone();
        let cancel_agent = peer_a.clone();
        let cancelled_task = tokio::spawn(async move {
            cancel_backend
                .record_progress(
                    &cancel_org,
                    &cancel_project,
                    WorkerProgressEntry {
                        ticket_id: cancel_ticket,
                        execution_id: None,
                        agent_id: cancel_agent,
                        note: "cancelled in-flight heartbeat".into(),
                        elapsed_secs_delta: 50,
                        percent_complete: None,
                        idempotency_key: Some("pg-cancel-1".into()),
                        recorded_at: now,
                    },
                )
                .await
        });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        cancelled_task.abort();
        let _ = cancelled_task.await;
        lock_tx.rollback().await.unwrap();

        let retry_after_cancel = pg_worker_backend
            .record_progress(
                &org_a,
                &race_project_id,
                WorkerProgressEntry {
                    ticket_id: race_parent_id.clone(),
                    execution_id: None,
                    agent_id: peer_a.clone(),
                    note: "retry after cancelled leader".into(),
                    elapsed_secs_delta: 50,
                    percent_complete: None,
                    idempotency_key: Some("pg-cancel-1".into()),
                    recorded_at: now,
                },
            )
            .await
            .unwrap();
        assert_eq!(retry_after_cancel.active_secs, done_usage.active_secs + 50);

        // 5e. Concurrent duplicate key awaits leader commit and never observes pre-commit usage.
        let mut lock_tx2 = db.pool.begin().await.unwrap();
        sqlx::query("SELECT id FROM projects WHERE org_id = $1 AND id = $2 FOR UPDATE")
            .bind(org_a.as_str())
            .bind(race_project_id.as_str())
            .fetch_one(&mut *lock_tx2)
            .await
            .unwrap();

        let expected_after_concurrent = retry_after_cancel.active_secs + 40;
        let b1 = pg_worker_backend.clone();
        let b2 = pg_worker_backend.clone();
        let o1 = org_a.clone();
        let o2 = org_a.clone();
        let g1 = race_project_id.clone();
        let g2 = race_project_id.clone();
        let t1 = race_parent_id.clone();
        let t2 = race_parent_id.clone();
        let a1 = peer_a.clone();
        let a2 = peer_a.clone();

        let leader = tokio::spawn(async move {
            b1.record_progress(
                &o1,
                &g1,
                WorkerProgressEntry {
                    ticket_id: t1,
                    execution_id: None,
                    agent_id: a1,
                    note: "concurrent leader".into(),
                    elapsed_secs_delta: 40,
                    percent_complete: None,
                    idempotency_key: Some("pg-concurrent-1".into()),
                    recorded_at: now,
                },
            )
            .await
        });
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        let follower = tokio::spawn(async move {
            b2.record_progress(
                &o2,
                &g2,
                WorkerProgressEntry {
                    ticket_id: t2,
                    execution_id: None,
                    agent_id: a2,
                    note: "concurrent follower".into(),
                    elapsed_secs_delta: 40,
                    percent_complete: None,
                    idempotency_key: Some("pg-concurrent-1".into()),
                    recorded_at: now,
                },
            )
            .await
        });
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        lock_tx2.rollback().await.unwrap();

        let leader_usage = leader.await.unwrap().unwrap();
        let follower_usage = follower.await.unwrap().unwrap();
        assert_eq!(leader_usage.active_secs, expected_after_concurrent);
        assert_eq!(follower_usage.active_secs, expected_after_concurrent);
    }

    // 6. Artifact upload redacts secrets and persists `artifact_references`.
    let (status, art_resp) = send(
        Method::POST,
        format!("/api/v1/worker/tasks/{ticket_a}/artifacts"),
        worker_a_token.clone(),
        Some(json!({
            "category": "evidence",
            "file_name": "pg-proof.txt",
            "content_type": "text/plain",
            "body": "Authorization: Bearer pg_secret_token_999999\nok=true\n"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    assert!(art_resp["redaction_count"].as_u64().unwrap() >= 1);
    let art_id = art_resp["artifact_id"].as_str().unwrap();
    assert!(
        repos
            .artifacts()
            .get_by_id(&org_a, art_id)
            .await
            .unwrap()
            .is_some()
    );

    // 7. Pull request creates and advances `review_gates` in PostgreSQL.
    let sha1 = sha_fill('a');
    let sha2 = sha_fill('b');
    let (status, pr1) = send(
        Method::POST,
        format!("/api/v1/worker/tasks/{ticket_a}/pull-requests"),
        worker_a_token.clone(),
        Some(json!({
            "repository": "example-org/postgres-worker",
            "pr_number": 101,
            "head_sha": sha1.as_str(),
            "base_branch": "main",
            "pr_url": "https://github.com/example-org/postgres-worker/pull/101"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(pr1["created"], true);
    assert_eq!(pr1["head_generation"], 0);

    let (status, pr2) = send(
        Method::POST,
        format!("/api/v1/worker/tasks/{ticket_a}/pull-requests"),
        worker_a_token.clone(),
        Some(json!({
            "repository": "example-org/postgres-worker",
            "pr_number": 101,
            "head_sha": sha2.as_str(),
            "base_branch": "main",
            "pr_url": "https://github.com/example-org/postgres-worker/pull/101"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(pr2["head_advanced"], true);
    assert_eq!(pr2["head_generation"], 1);

    let stored_gate = repos
        .review_gates()
        .get_gate(&org_a, &PullRequestRef::new(repo, 101).unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored_gate.head_generation(), 1);

    // Stop ticket propagates to execution_runs and surfaces immediately on progress.
    repos
        .work()
        .set_ticket_stop(
            &org_a,
            &ticket_a,
            &StopControl::new(StopScope::Ticket, "PG operator stop").unwrap(),
        )
        .await
        .unwrap();
    let (status, stopped) = send(
        Method::POST,
        format!("/api/v1/worker/tasks/{ticket_a}/progress"),
        worker_a_token,
        Some(json!({"note": "Post-stop heartbeat", "elapsed_secs_delta": 0})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(stopped["directives"]["should_stop"], true);
    assert_eq!(stopped["directives"]["stop_scope"], "ticket");

    db.cleanup().await;
}

#[tokio::test]
async fn postgres_owner_workspace_api_and_saved_views_migration() {
    let Some(db) = TestDb::setup().await else {
        return;
    };

    let repos = Repositories::new(db.pool.clone());
    let org_id = OrgId::new("org_owner_pg").unwrap();
    let team_id = TeamId::new("team_owner_pg").unwrap();
    let agent_id = AgentId::new("agent_owner_pg").unwrap();
    let product_id = ProductId::new("prod_owner_pg").unwrap();
    let project_id = ProjectId::new("project_owner_pg").unwrap();

    repos
        .roster()
        .create_organization(&Organization::new(org_id.clone(), "Owner PG", "owner-pg").unwrap())
        .await
        .unwrap();
    repos
        .roster()
        .create_team(&Team::new(team_id.clone(), org_id.clone(), "Core", "CORE").unwrap())
        .await
        .unwrap();
    repos
        .roster()
        .create_agent(
            &Agent::new(
                agent_id.clone(),
                org_id.clone(),
                team_id.clone(),
                "PG Codex Builder",
                "engineer",
                RuntimeKind::Codex,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    repos
        .policy()
        .upsert_product(&sample_product(&org_id, &product_id))
        .await
        .unwrap();
    repos
        .policy()
        .upsert_product_policy(&ProductPolicy {
            org_id: org_id.clone(),
            product_id: product_id.clone(),
            scope: PolicyScope::new(
                [RepoIdentifier::parse("acme/pg-dispatch").unwrap()],
                [TargetEnvironment::new("dev", EnvironmentTier::Development).unwrap()],
                [ActionType::ReadRepo, ActionType::OpenPullRequest],
            )
            .unwrap(),
            execution_guardrails: ExecutionGuardrails::default(),
            project_guardrails: ProjectGuardrails::default(),
        })
        .await
        .unwrap();
    let now = Utc::now();
    repos
        .work()
        .create_project(&ProjectRecord {
            id: project_id.clone(),
            org_id: org_id.clone(),
            product_id: product_id.clone(),
            title: "PG Owner Project".into(),
            description: "Backed by Postgres".into(),
            status: ProjectStatus::Active,
            usage: ProjectUsage::default(),
            created_at: now,
            updated_at: now,
        })
        .await
        .unwrap();

    let bearer = format!("{NATIVE_OWNER_TOKEN_PREFIX}pg_owner_workspace_test");
    repos
        .sessions()
        .create(OwnerSession::new(
            "sess_pg_owner_1".into(),
            hash_native_owner_token(&bearer),
            SessionKind::NativeBearer,
            "owner-pg-sub".into(),
            None,
            Some("PG Owner".into()),
            None,
            now,
            now + ChronoDuration::hours(4),
        ))
        .await
        .unwrap();

    let config = Arc::new(
        ServerConfig::from_map(&std::collections::HashMap::new()).expect("default server config"),
    );
    let state = AppState::with_postgres(config, db.pool.clone());
    let app = build_router(state).expect("router");

    let send = |method: Method, uri: String, body: Option<Value>| {
        let app = app.clone();
        let bearer = bearer.clone();
        async move {
            let mut req = Request::builder()
                .method(method)
                .uri(uri)
                .header(header::AUTHORIZATION, format!("Bearer {bearer}"));
            let payload = if let Some(b) = body {
                req = req.header(header::CONTENT_TYPE, "application/json");
                Body::from(serde_json::to_vec(&b).unwrap())
            } else {
                Body::empty()
            };
            let resp = app.oneshot(req.body(payload).unwrap()).await.unwrap();
            let status = resp.status();
            let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
            let parsed: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
            (status, parsed)
        }
    };

    // Quick-create ticket -> block -> restore prior_stage -> stop ticket.
    let (status, created) = send(
        Method::POST,
        "/api/v1/tickets".into(),
        Some(json!({
            "org_id": org_id.as_str(),
            "product_id": product_id.as_str(),
            "project_id": project_id.as_str(),
            "title": "PG Kanban Ticket",
            "stage": "ready",
            "assigned_agent_id": agent_id.as_str()
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let ticket_id = created["id"].as_str().unwrap().to_string();

    let (status, blocked) = send(
        Method::POST,
        format!("/api/v1/tickets/{ticket_id}/stage?org_id={org_id}"),
        Some(json!({
            "target_stage": "blocked",
            "blocker": {
                "reason": "Waiting on schema review",
                "owner": "owner",
                "next_action": "Approve migration"
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(blocked["stage"], "blocked");
    assert_eq!(blocked["blocker"]["prior_stage"], "ready");

    let (status, restored) = send(
        Method::POST,
        format!("/api/v1/tickets/{ticket_id}/stage?org_id={org_id}"),
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(restored["stage"], "ready");

    // Atomic PATCH rollback in Postgres: failing transition to Done leaves title unchanged.
    let (status, _) = send(
        Method::PATCH,
        format!("/api/v1/tickets/{ticket_id}?org_id={org_id}"),
        Some(json!({
            "title": "Must roll back in PG",
            "stage": "done",
            "pr_merged": true,
            "verified": true
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    let (status, after_rollback) = send(
        Method::GET,
        format!("/api/v1/tickets/{ticket_id}?org_id={org_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(after_rollback["ticket"]["title"], "PG Kanban Ticket");
    assert_eq!(after_rollback["ticket"]["stage"], "ready");

    // Move to in_review and verify multi-PR review gate lock inside the same transaction.
    let (status, _) = send(
        Method::POST,
        format!("/api/v1/tickets/{ticket_id}/stage?org_id={org_id}"),
        Some(json!({ "target_stage": "in_review" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let pg_repo = RepoIdentifier::parse("acme/pg-dispatch").unwrap();
    let pg_sha = sha_fill('c');
    let pg_tkt = TicketId::new(&ticket_id).unwrap();
    let pr_a = PullRequestRef::new(pg_repo.clone(), 10).unwrap();
    let mut gate_a = ReviewGate::new(
        pr_a.clone(),
        "author",
        pg_sha.clone(),
        ReviewPolicy::default(),
    )
    .unwrap();
    gate_a
        .record_review_for_current_generation(
            ReviewRecord::new(
                ReviewId::new("rev_pg_10").unwrap(),
                pr_a,
                "rev1",
                pg_sha.clone(),
                ReviewVerdict::Approve,
                1,
                "lgtm",
            )
            .unwrap(),
        )
        .unwrap();
    repos
        .review_gates()
        .create_gate(&org_id, Some(&pg_tkt), &gate_a)
        .await
        .unwrap();

    let pr_b = PullRequestRef::new(pg_repo, 11).unwrap();
    let gate_b = ReviewGate::new(
        pr_b.clone(),
        "author",
        pg_sha.clone(),
        ReviewPolicy::default(),
    )
    .unwrap();
    repos
        .review_gates()
        .create_gate(&org_id, Some(&pg_tkt), &gate_b)
        .await
        .unwrap();

    // Unapproved sibling PR #11 blocks completion even though PR #10 is approved.
    let (status, _) = send(
        Method::POST,
        format!("/api/v1/tickets/{ticket_id}/stage?org_id={org_id}"),
        Some(json!({
            "target_stage": "done",
            "pr_merged": true,
            "verified": true
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);

    // Approving PR #11 unlocks completion atomically.
    repos
        .review_gates()
        .record_review(
            &org_id,
            &pr_b,
            ReviewRecord::new(
                ReviewId::new("rev_pg_11").unwrap(),
                pr_b.clone(),
                "rev2",
                pg_sha,
                ReviewVerdict::Approve,
                1,
                "lgtm",
            )
            .unwrap(),
            None,
        )
        .await
        .unwrap();
    let (status, pg_done) = send(
        Method::POST,
        format!("/api/v1/tickets/{ticket_id}/stage?org_id={org_id}"),
        Some(json!({
            "target_stage": "done",
            "pr_merged": true,
            "verified": true
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(pg_done["stage"], "done");

    let (status, stopped) = send(
        Method::POST,
        format!("/api/v1/tickets/{ticket_id}/stop?org_id={org_id}"),
        Some(json!({ "reason": "Hold for audit" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(stopped["scope"], "ticket");

    // Dashboard & Search.
    let (status, dash) = send(
        Method::GET,
        format!("/api/v1/dashboard?org_id={org_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(dash["attention"]["stopped_tickets"], 1);
    assert_eq!(dash["agent_pulse"]["total_agents"], 1);

    let (status, search) = send(
        Method::GET,
        format!("/api/v1/search?org_id={org_id}&q=Kanban"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(search["tickets"].as_array().unwrap().len(), 1);

    // Saved views CRUD backed by 0007_saved_views.sql.
    let (status, view) = send(
        Method::POST,
        "/api/v1/saved-views".into(),
        Some(json!({
            "org_id": org_id.as_str(),
            "name": "PG List View",
            "layout": "list",
            "filters": { "blocked_only": false, "product_id": product_id.as_str() }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let view_id = view["id"].as_str().unwrap().to_string();

    let (status, views) = send(
        Method::GET,
        format!("/api/v1/saved-views?org_id={org_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(views["views"].as_array().unwrap().len(), 1);

    let (status, deleted) = send(
        Method::DELETE,
        format!("/api/v1/saved-views/{view_id}?org_id={org_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(deleted["deleted"], true);

    // Extended owner workspace API parity backed by 0008_workspace_extensions.sql:
    // 1. Agents & Teams update (model/profile/runtime) + worker token rotation + roster request.
    let (status, agents_resp) =
        send(Method::GET, format!("/api/v1/agents?org_id={org_id}"), None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(agents_resp["agents"].as_array().unwrap().len(), 1);

    sqlx::query(
        r#"
        INSERT INTO linked_hosts (id, org_id, name, kind, token_hash, status, installed_runtimes_json)
        VALUES ('pg-worker-hold', $1, 'PG Worker Hold', 'remote', 'test-hash-pg-worker-hold', 'active', '{"antigravity": true}'::jsonb)
        "#,
    )
    .bind(org_id.as_str())
    .execute(&db.pool)
    .await
    .unwrap();

    let (status, updated_agent) = send(
        Method::PATCH,
        format!("/api/v1/agents/{agent_id}?org_id={org_id}"),
        Some(json!({
            "runtime_kind": "antigravity",
            "host_id": "pg-worker-hold",
            "availability": "paused",
            "model": "pg-model-v1",
            "profile": "reviewer"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(updated_agent["runtime"], "antigravity");
    assert_eq!(updated_agent["model"], "pg-model-v1");
    assert_eq!(updated_agent["profile"], "reviewer");

    let (status, rotated_tok) = send(
        Method::POST,
        format!("/api/v1/agents/{agent_id}/tokens/rotate?org_id={org_id}"),
        Some(json!({ "label": "pg-rotated", "ttl_secs": 3600 })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        rotated_tok["bearer_token"]
            .as_str()
            .unwrap()
            .starts_with("dsp_wrk_")
    );

    let (status, roster_req) = send(
        Method::POST,
        "/api/v1/agents/roster-requests".into(),
        Some(json!({
            "org_id": org_id.as_str(),
            "action": "hire",
            "proposed_name": "PG QA Agent",
            "proposed_role": "qa",
            "target_team_id": team_id.as_str(),
            "proposed_runtime": "codex",
            "justification": "Expand verification capacity"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let card_id = roster_req["decision_card"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    // 2. Decision Inbox list + resolve + 409 double-resolve.
    let (status, inbox) = send(
        Method::GET,
        format!("/api/v1/inbox?org_id={org_id}&status=pending"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        inbox["cards"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["id"] == card_id.as_str())
    );

    let (status, resolved) = send(
        Method::POST,
        format!("/api/v1/inbox/{card_id}/resolve?org_id={org_id}"),
        Some(json!({ "action": "accept", "note": "Approved in PG test" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(resolved["card"]["status"], "resolved");

    let (status, _) = send(
        Method::POST,
        format!("/api/v1/inbox/{card_id}/resolve?org_id={org_id}"),
        Some(json!({ "action": "accept" })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);

    // 3. Projects create (with scope narrowing + persisted per-project guardrails) + Stop Project + Routines.
    let (status, new_project) = send(
        Method::POST,
        "/api/v1/projects".into(),
        Some(json!({
            "org_id": org_id.as_str(),
            "product_id": product_id.as_str(),
            "title": "PG Narrowed Project",
            "allowed_actions": ["read_repo"],
            "guardrails": {
                "max_active_secs": 3600,
                "max_attempts": 6,
                "max_review_rounds": 2
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let new_project_id = new_project["id"].as_str().unwrap().to_string();

    // Confirm custom per-project guardrails persist across GET /api/v1/projects in PostgreSQL.
    let (status, pg_projects) = send(
        Method::GET,
        format!("/api/v1/projects?org_id={org_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let pg_narrowed = pg_projects["projects"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["id"] == new_project_id.as_str())
        .unwrap();
    assert_eq!(pg_narrowed["guardrails"]["max_active_secs"], 3600);
    assert_eq!(pg_narrowed["guardrails"]["max_attempts"], 6);
    assert_eq!(pg_narrowed["guardrails"]["max_review_rounds"], 2);

    // Verify unknown-outcome hold reconciliation in PostgreSQL releases execution_runs active lock
    // and that ask_question keeps the card pending without releasing the hold.
    let hold_exec_id = ExecutionId::new("exec_pg_hold_1").unwrap();
    let hold_run = ExecutionRecord::from_persisted(
        hold_exec_id.clone(),
        org_id.clone(),
        project_id.clone(),
        TicketId::new(&ticket_id).unwrap(),
        Vec::new(),
        agent_id.clone(),
        Some(HostId::new("pg-worker-hold").unwrap()),
        ExecutionOutcome::UnknownHold,
        None,
        Some("PG simulated transport disconnect".into()),
        None,
    )
    .unwrap();
    repos.work().insert_execution_run(&hold_run).await.unwrap();

    let hold_card_id = DecisionCardId::new("card_pg_hold_1").unwrap();
    let hold_card = DecisionCard::new(
        hold_card_id.clone(),
        org_id.clone(),
        product_id.clone(),
        "PG Unknown-Outcome Hold",
        DecisionCardKind::EscalationHoldResolution {
            execution_id: Some(hold_exec_id.clone()),
            reason: "Lost worker heartbeat".into(),
            is_unknown_outcome_hold: true,
        },
    )
    .unwrap()
    .with_context(
        Some(project_id.clone()),
        Some(TicketId::new(&ticket_id).unwrap()),
        None,
    )
    .unwrap();
    repos
        .decisions()
        .create_decision_card(&hold_card)
        .await
        .unwrap();

    // Non-host agent edit succeeds even while agent holds an active execution lock with same host,
    // while an actual host_id change still returns 409 Conflict.
    let (status, pg_busy_patch) = send(
        Method::PATCH,
        format!("/api/v1/agents/{agent_id}?org_id={org_id}"),
        Some(json!({ "host_id": "pg-worker-hold", "model": "codex-pg-busy-ok" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(pg_busy_patch["model"], "codex-pg-busy-ok");

    let (status, _) = send(
        Method::PATCH,
        format!("/api/v1/agents/{agent_id}?org_id={org_id}"),
        Some(json!({ "host_id": "pg-worker-other" })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);

    // `ask_question` keeps the hold card pending.
    let (status, pg_asked) = send(
        Method::POST,
        format!("/api/v1/inbox/{hold_card_id}/resolve?org_id={org_id}"),
        Some(json!({ "action": "ask_question", "note": "Did any migration run?" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(pg_asked["card"]["status"], "pending");

    // `accept` without `terminal_outcome` fails with 400; with explicit `cancelled` reconciles DB.
    let (status, _) = send(
        Method::POST,
        format!("/api/v1/inbox/{hold_card_id}/resolve?org_id={org_id}"),
        Some(json!({ "action": "accept" })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (status, pg_reconciled) = send(
        Method::POST,
        format!("/api/v1/inbox/{hold_card_id}/resolve?org_id={org_id}"),
        Some(json!({
            "action": "accept",
            "terminal_outcome": "cancelled",
            "note": "Confirmed aborted remotely"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(pg_reconciled["card"]["status"], "resolved");
    let active_after = repos
        .work()
        .list_active_execution_run_records_for_org(&org_id)
        .await
        .unwrap();
    assert!(
        !active_after
            .iter()
            .any(|r| r.record.execution_id() == &hold_exec_id),
        "reconciled hold execution must release active ownership lock in Postgres"
    );

    // Order-independent unblock in Postgres: rejecting one card on a blocked ticket latches
    // `tickets.decision_rejection_hold` so accepting a sibling card does NOT auto-unblock.
    let (status, blk_tkt) = send(
        Method::POST,
        "/api/v1/tickets".into(),
        Some(json!({
            "org_id": org_id.as_str(),
            "product_id": product_id.as_str(),
            "project_id": project_id.as_str(),
            "title": "PG Multi-Card Blocked Ticket",
            "stage": "ready"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let blk_tkt_id = TicketId::new(blk_tkt["id"].as_str().unwrap()).unwrap();
    let (status, _) = send(
        Method::POST,
        format!("/api/v1/tickets/{blk_tkt_id}/stage?org_id={org_id}"),
        Some(json!({
            "target_stage": "blocked",
            "blocker": {
                "reason": "Awaiting two cards",
                "owner": "owner",
                "next_action": "Resolve both"
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let pg_card_a = DecisionCardId::new("card_pg_r2_a").unwrap();
    let pg_card_b = DecisionCardId::new("card_pg_r2_b").unwrap();
    repos
        .decisions()
        .create_decision_card(
            &DecisionCard::new(
                pg_card_a.clone(),
                org_id.clone(),
                product_id.clone(),
                "PG Plan Approval",
                DecisionCardKind::PlanActionApproval {
                    summary: "Guarded plan".into(),
                    action: ActionType::OpenPullRequest,
                    target_environment: None,
                    repository: Some(RepoIdentifier::parse("acme/pg-dispatch").unwrap()),
                },
            )
            .unwrap()
            .with_context(Some(project_id.clone()), Some(blk_tkt_id.clone()), None)
            .unwrap(),
        )
        .await
        .unwrap();
    repos
        .decisions()
        .create_decision_card(
            &DecisionCard::new(
                pg_card_b.clone(),
                org_id.clone(),
                product_id.clone(),
                "PG Clarification",
                DecisionCardKind::ClarificationQuestion {
                    question: "Confirm scope?".into(),
                    options: vec!["Confirmed".into()],
                },
            )
            .unwrap()
            .with_context(Some(project_id.clone()), Some(blk_tkt_id.clone()), None)
            .unwrap(),
        )
        .await
        .unwrap();
    let (status, _) = send(
        Method::POST,
        format!("/api/v1/inbox/{pg_card_a}/resolve?org_id={org_id}"),
        Some(json!({ "action": "request_changes", "note": "Needs revision" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, pg_sibling) = send(
        Method::POST,
        format!("/api/v1/inbox/{pg_card_b}/resolve?org_id={org_id}"),
        Some(json!({ "action": "accept" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(pg_sibling["ticket_unblocked"], false);
    let (status, pg_blk_after) = send(
        Method::GET,
        format!("/api/v1/tickets/{blk_tkt_id}?org_id={org_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(pg_blk_after["ticket"]["stage"], "blocked");

    // Leaving `blocked` via non-owner WorkRepository (used by Linear sync) MUST clear
    // `tickets.decision_rejection_hold` so a fresh block cycle can auto-unblock cleanly.
    repos
        .work()
        .update_ticket_workflow(
            &org_id,
            &blk_tkt_id,
            &TicketWorkflow::new_with_kind(TicketStage::Ready, TicketKind::Code).unwrap(),
        )
        .await
        .unwrap();
    repos
        .work()
        .update_ticket_workflow(
            &org_id,
            &blk_tkt_id,
            &TicketWorkflow::new_blocked_with_kind(
                dispatch_core::BlockerState {
                    reason: "Fresh block cycle".into(),
                    owner: "owner".into(),
                    next_action: "Confirm".into(),
                    prior_stage: TicketStage::Ready,
                },
                TicketKind::Code,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let pg_card_c = DecisionCardId::new("card_pg_r3_c").unwrap();
    repos
        .decisions()
        .create_decision_card(
            &DecisionCard::new(
                pg_card_c.clone(),
                org_id.clone(),
                product_id.clone(),
                "PG Fresh Cycle Clarification",
                DecisionCardKind::ClarificationQuestion {
                    question: "Proceed now?".into(),
                    options: vec!["Proceed".into()],
                },
            )
            .unwrap()
            .with_context(Some(project_id.clone()), Some(blk_tkt_id.clone()), None)
            .unwrap(),
        )
        .await
        .unwrap();
    let (status, pg_fresh_acc) = send(
        Method::POST,
        format!("/api/v1/inbox/{pg_card_c}/resolve?org_id={org_id}"),
        Some(json!({ "action": "accept" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(pg_fresh_acc["ticket_unblocked"], true);

    let (status, stopped_project) = send(
        Method::POST,
        format!("/api/v1/projects/{new_project_id}/stop?org_id={org_id}"),
        Some(json!({ "reason": "PG stop project verification" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(stopped_project["scope"], "project");

    let (status, routine) = send(
        Method::POST,
        "/api/v1/routines".into(),
        Some(json!({
            "org_id": org_id.as_str(),
            "product_id": product_id.as_str(),
            "name": "PG Nightly Check",
            "schedule_cron": "0 3 * * *",
            "prompt_template": "Verify nightly builds"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let routine_id = routine["id"].as_str().unwrap().to_string();

    let (status, paused_routine) = send(
        Method::PATCH,
        format!("/api/v1/routines/{routine_id}?org_id={org_id}"),
        Some(json!({ "enabled": false })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(paused_routine["enabled"], false);

    // 4. Products policy update (scope narrowing conflict + generic auto_merge_repositories) + Settings + Linear mappings + AI chat.
    let (status, _) = send(
        Method::PATCH,
        format!("/api/v1/products/{product_id}/policy?org_id={org_id}"),
        Some(json!({
            "allowed_repositories": ["acme/dispatch"],
            "auto_merge_repositories": ["acme/dispatch"]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);

    let (status, proj) = send(
        Method::PATCH,
        format!("/api/v1/products/{product_id}/policy?org_id={org_id}"),
        Some(json!({
            "allowed_repositories": ["acme/pg-dispatch", "acme/dispatch"],
            "auto_merge_repositories": ["acme/pg-dispatch"]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(proj["auto_merge_repositories"], json!(["acme/pg-dispatch"]));

    let (status, lm) = send(
        Method::PATCH,
        format!("/api/v1/settings/linear-mappings/{team_id}?org_id={org_id}"),
        Some(json!({
            "mappings": [
                { "stage": "backlog", "linear_state_id": "pg_st_1", "linear_state_name": "Backlog", "linear_state_type": "backlog" },
                { "stage": "done", "linear_state_id": "pg_st_6", "linear_state_name": "Done", "linear_state_type": "completed" }
            ]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(lm["mappings"].as_array().unwrap().len(), 2);

    let (status, settings) = send(
        Method::GET,
        format!("/api/v1/settings?org_id={org_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        settings["linear_team_mappings"][0]["mappings"]
            .as_array()
            .unwrap()
            .len(),
        2
    );

    let (status, ai_resp) = send(
        Method::POST,
        "/api/v1/ai/chat".into(),
        Some(json!({
            "org_id": org_id.as_str(),
            "message": "Summarize PG workspace status",
            "context": { "route": "/projects", "project_id": new_project_id }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(ai_resp["status"], "unconfigured");

    db.cleanup().await;
}

#[tokio::test]
async fn migration_0009_rewrites_existing_pre_rename_data() {
    let Some(url) = test_database_url() else {
        return;
    };

    let schema = format!("dispatch_mig0009_{:016x}", rand::random::<u64>());
    let admin_pool = PgPoolOptions::new()
        .max_connections(2)
        .acquire_timeout(Duration::from_secs(10))
        .connect(&url)
        .await
        .expect("connect admin pool to TEST_DATABASE_URL");

    sqlx::query(&format!(r#"CREATE SCHEMA "{schema}""#))
        .execute(&admin_pool)
        .await
        .expect("create isolated schema for migration 0009 test");

    let schema_for_hook = schema.clone();
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .acquire_timeout(Duration::from_secs(10))
        .after_connect(move |conn, _meta| {
            let stmt = format!(r#"SET search_path TO "{schema_for_hook}""#);
            Box::pin(async move {
                sqlx::query(&stmt).execute(conn).await?;
                Ok(())
            })
        })
        .connect(&url)
        .await
        .expect("connect schema-scoped pool");

    // Apply pre-rename migrations 0001..=0008 in exact order.
    let pre_migrations = [
        include_str!("../migrations/0001_initial_schema.sql"),
        include_str!("../migrations/0002_review_record_dismissals.sql"),
        include_str!("../migrations/0003_linear_sync_state.sql"),
        include_str!("../migrations/0004_linear_agent_identities.sql"),
        include_str!("../migrations/0005_runtime_sessions.sql"),
        include_str!("../migrations/0006_drop_hermes_runtime.sql"),
        include_str!("../migrations/0007_saved_views.sql"),
        include_str!("../migrations/0008_workspace_extensions.sql"),
    ];
    for (idx, sql) in pre_migrations.iter().enumerate() {
        let mut tx = pool.begin().await.expect("begin pre-migration tx");
        sqlx::raw_sql(sql)
            .execute(&mut *tx)
            .await
            .unwrap_or_else(|err| panic!("pre-migration {:04} failed: {err}", idx + 1));
        tx.commit().await.expect("commit pre-migration tx");
    }

    // Seed realistic pre-rename rows across all tables touched by 0009.
    sqlx::query(
        r#"
        INSERT INTO organizations (id, name, slug)
        VALUES ('org_mig9', 'Migration Org', 'mig-org')
        "#,
    )
    .execute(&pool)
    .await
    .expect("seed org");

    sqlx::query(
        r#"
        INSERT INTO teams (id, org_id, name, team_key)
        VALUES ('team_mig9', 'org_mig9', 'Core', 'MIG')
        "#,
    )
    .execute(&pool)
    .await
    .expect("seed team");

    sqlx::query(
        r#"
        INSERT INTO agents (id, org_id, team_id, name, role, runtime_kind, status)
        VALUES ('agent_mig9', 'org_mig9', 'team_mig9', 'Mig Builder', 'engineer', 'codex', 'active')
        "#,
    )
    .execute(&pool)
    .await
    .expect("seed agent");

    sqlx::query(
        r#"
        INSERT INTO project_policies (
            project_id, org_id, allowed_repositories, allowed_actions, auto_merge_repositories,
            stall_timeout_secs, soft_checkpoint_secs, hard_ceiling_secs,
            max_active_secs, max_attempts, max_review_rounds
        )
        VALUES (
            'prod_1', 'org_mig9', ARRAY['acme/dispatch'], ARRAY['read_repo', 'open_pull_request'],
            ARRAY['acme/dispatch'], 600, 2700, 5400, 14400, 15, 3
        )
        "#,
    )
    .execute(&pool)
    .await
    .expect("seed project_policies");

    sqlx::query(
        r#"
        INSERT INTO project_policy_environments (project_id, environment_name, environment_tier)
        VALUES ('prod_1', 'staging', 'staging')
        "#,
    )
    .execute(&pool)
    .await
    .expect("seed project_policy_environments");

    sqlx::query(
        r#"
        INSERT INTO goals (
            id, org_id, project_id, title, description, status,
            active_secs, attempts, review_rounds,
            max_active_secs, max_attempts, max_review_rounds
        )
        VALUES (
            'proj_1', 'org_mig9', 'prod_1', 'Pre-Rename Goal', 'Legacy row', 'active',
            120, 2, 1, 7200, 10, 2
        )
        "#,
    )
    .execute(&pool)
    .await
    .expect("seed goals");

    sqlx::query(
        r#"
        INSERT INTO goal_scopes (goal_id, org_id, project_id, allowed_repositories, allowed_actions)
        VALUES ('proj_1', 'org_mig9', 'prod_1', ARRAY['acme/dispatch'], ARRAY['read_repo'])
        "#,
    )
    .execute(&pool)
    .await
    .expect("seed goal_scopes");

    sqlx::query(
        r#"
        INSERT INTO goal_scope_environments (goal_id, environment_name, environment_tier)
        VALUES ('proj_1', 'staging', 'staging')
        "#,
    )
    .execute(&pool)
    .await
    .expect("seed goal_scope_environments");

    sqlx::query(
        r#"
        INSERT INTO tickets (
            id, org_id, project_id, goal_id, assigned_agent_id, title, description, kind, stage
        )
        VALUES (
            'tkt_mig9', 'org_mig9', 'prod_1', 'proj_1', 'agent_mig9',
            'Pre-Rename Ticket', 'Legacy ticket', 'code', 'in_progress'
        )
        "#,
    )
    .execute(&pool)
    .await
    .expect("seed tickets");

    sqlx::query(
        r#"
        INSERT INTO routines (
            id, org_id, project_id, goal_id, assigned_agent_id,
            name, schedule_cron, prompt_template, enabled
        )
        VALUES (
            'rtn_mig9', 'org_mig9', 'prod_1', 'proj_1', 'agent_mig9',
            'Nightly Check', '0 9 * * 1-5', 'Run nightly verification', TRUE
        )
        "#,
    )
    .execute(&pool)
    .await
    .expect("seed routines");

    sqlx::query(
        r#"
        INSERT INTO execution_runs (
            id, org_id, goal_id, ticket_id, agent_id, outcome, stop_requested
        )
        VALUES (
            'exec_mig9', 'org_mig9', 'proj_1', 'tkt_mig9', 'agent_mig9', 'cancelling', 'goal'
        )
        "#,
    )
    .execute(&pool)
    .await
    .expect("seed execution_runs with stop_requested = 'goal'");

    sqlx::query(
        r#"
        INSERT INTO stop_controls (org_id, scope, goal_id, ticket_id, reason)
        VALUES ('org_mig9', 'goal', 'proj_1', NULL, 'Pre-rename goal halt')
        "#,
    )
    .execute(&pool)
    .await
    .expect("seed stop_controls with scope = 'goal'");

    sqlx::query(
        r#"
        INSERT INTO saved_views (id, org_id, name, layout, filters)
        VALUES
            ('view_both', 'org_mig9', 'Both Keys', 'board', '{"project_id": "prod_1", "goal_id": "proj_1", "blocked_only": true}'::jsonb),
            ('view_prod_only', 'org_mig9', 'Product Only', 'list', '{"project_id": "prod_1"}'::jsonb),
            ('view_proj_only', 'org_mig9', 'Project Only', 'board', '{"goal_id": "proj_1"}'::jsonb)
        "#,
    )
    .execute(&pool)
    .await
    .expect("seed saved_views with pre-rename JSONB filter keys");

    // Apply migration 0009 transactionally against the populated pre-rename schema.
    let mut tx = pool.begin().await.expect("begin migration 0009 tx");
    sqlx::raw_sql(include_str!(
        "../migrations/0009_rename_products_and_projects.sql"
    ))
    .execute(&mut *tx)
    .await
    .expect("migration 0009 must succeed against populated pre-rename data");
    tx.commit().await.expect("commit migration 0009 tx");

    let repos = Repositories::new(pool.clone());
    let org_id = OrgId::new("org_mig9").unwrap();
    let prod_id = ProductId::new("prod_1").unwrap();
    let proj_id = ProjectId::new("proj_1").unwrap();
    let ticket_id = TicketId::new("tkt_mig9").unwrap();
    let exec_id = ExecutionId::new("exec_mig9").unwrap();

    // 1. Policy, Work, and Routine rows read cleanly through Repositories.
    let policy = repos
        .policy()
        .get_product_policy(&org_id, &prod_id)
        .await
        .expect("get_product_policy")
        .expect("product policy exists after 0009");
    assert_eq!(policy.product_id, prod_id);
    assert!(
        policy
            .scope
            .repositories()
            .contains(&RepoIdentifier::parse("acme/dispatch").unwrap())
    );
    assert!(
        policy
            .scope
            .environments()
            .contains(&TargetEnvironment::new("staging", EnvironmentTier::Staging).unwrap())
    );

    let project_scope = repos
        .policy()
        .get_project_scope(&org_id, &proj_id)
        .await
        .expect("get_project_scope")
        .expect("project scope exists after 0009");
    assert_eq!(project_scope.product_id(), &prod_id);
    assert_eq!(project_scope.project_id(), &proj_id);

    let project = repos
        .work()
        .get_project(&org_id, &proj_id)
        .await
        .expect("get_project")
        .expect("project exists after 0009");
    assert_eq!(project.product_id, prod_id);
    assert_eq!(project.usage.active_secs, 120);
    assert_eq!(project.usage.attempts, 2);
    assert_eq!(project.usage.review_rounds, 1);

    let ticket = repos
        .work()
        .get_ticket(&org_id, &ticket_id)
        .await
        .expect("get_ticket")
        .expect("ticket exists after 0009");
    assert_eq!(ticket.product_id, prod_id);
    assert_eq!(ticket.project_id, proj_id);

    let routine = repos
        .work()
        .get_routine(&org_id, "rtn_mig9")
        .await
        .expect("get_routine")
        .expect("routine exists after 0009");
    assert_eq!(routine.product_id, prod_id);
    assert_eq!(routine.project_id.as_ref(), Some(&proj_id));

    // 2. Execution run and stop control rows migrated 'goal' -> 'project' cleanly.
    let exec = repos
        .work()
        .get_execution_run(&org_id, &exec_id)
        .await
        .expect("get_execution_run")
        .expect("execution exists after 0009");
    assert_eq!(exec.project_id(), &proj_id);
    assert_eq!(exec.outcome(), ExecutionOutcome::Cancelling);
    assert_eq!(exec.stop_requested(), Some(StopScope::Project));

    let stops = repos
        .work()
        .list_stop_controls(&org_id)
        .await
        .expect("list_stop_controls");
    assert_eq!(stops.projects.len(), 1);
    assert_eq!(stops.projects[0].0, proj_id);
    assert_eq!(stops.projects[0].1.scope(), StopScope::Project);
    assert_eq!(stops.projects[0].1.reason(), "Pre-rename goal halt");

    let stop_scope_raw: String =
        sqlx::query_scalar("SELECT scope FROM stop_controls WHERE project_id = 'proj_1'")
            .fetch_one(&pool)
            .await
            .expect("query raw stop_controls.scope");
    assert_eq!(stop_scope_raw, "project");

    let exec_stop_raw: String =
        sqlx::query_scalar("SELECT stop_requested FROM execution_runs WHERE id = 'exec_mig9'")
            .fetch_one(&pool)
            .await
            .expect("query raw execution_runs.stop_requested");
    assert_eq!(exec_stop_raw, "project");

    // 3. Saved view JSONB filters rewrote both keys atomically without clobbering.
    let views = repos
        .saved_views()
        .list_saved_views_for_org(&org_id)
        .await
        .expect("list_saved_views_for_org");
    assert_eq!(views.len(), 3);
    let view_both = views
        .iter()
        .find(|v| v.id == "view_both")
        .expect("view_both");
    assert_eq!(view_both.filters.product_id.as_ref(), Some(&prod_id));
    assert_eq!(view_both.filters.project_id.as_ref(), Some(&proj_id));
    assert!(view_both.filters.blocked_only);

    let view_prod = views
        .iter()
        .find(|v| v.id == "view_prod_only")
        .expect("view_prod_only");
    assert_eq!(view_prod.filters.product_id.as_ref(), Some(&prod_id));
    assert_eq!(view_prod.filters.project_id, None);

    let view_proj = views
        .iter()
        .find(|v| v.id == "view_proj_only")
        .expect("view_proj_only");
    assert_eq!(view_proj.filters.product_id, None);
    assert_eq!(view_proj.filters.project_id.as_ref(), Some(&proj_id));

    // 4. Attempting to write legacy 'goal' stop values fails with SQLSTATE 23514 (check_violation).
    let stop_err = sqlx::query(
        r#"
        INSERT INTO stop_controls (org_id, scope, project_id, ticket_id, reason)
        VALUES ('org_mig9', 'goal', 'proj_1', NULL, 'legacy goal scope must fail')
        "#,
    )
    .execute(&pool)
    .await
    .expect_err("stop_controls CHECK constraint must reject 'goal'");
    assert_eq!(
        stop_err
            .as_database_error()
            .and_then(|db_err| db_err.code())
            .as_deref(),
        Some("23514")
    );

    let exec_err = sqlx::query(
        r#"
        UPDATE execution_runs
        SET stop_requested = 'goal'
        WHERE id = 'exec_mig9'
        "#,
    )
    .execute(&pool)
    .await
    .expect_err("execution_runs CHECK constraint must reject 'goal'");
    assert_eq!(
        exec_err
            .as_database_error()
            .and_then(|db_err| db_err.code())
            .as_deref(),
        Some("23514")
    );

    // 5. Catalog constraint names across the migrated schema contain zero residual `goal` names,
    // and secondary unique/FK constraints reflect the renamed Product/Project columns.
    let residual_goal_constraints: Vec<String> = sqlx::query_scalar(
        r#"
        SELECT c.conname::text
        FROM pg_constraint c
        JOIN pg_namespace n ON n.oid = c.connamespace
        WHERE n.nspname = current_schema()
          AND c.conname ILIKE '%goal%'
        ORDER BY c.conname
        "#,
    )
    .fetch_all(&pool)
    .await
    .expect("query residual goal constraint names");
    assert!(
        residual_goal_constraints.is_empty(),
        "expected zero residual goal constraint names, found: {residual_goal_constraints:?}"
    );

    let migrated_constraints: Vec<String> = sqlx::query_scalar(
        r#"
        SELECT c.conname::text
        FROM pg_constraint c
        JOIN pg_namespace n ON n.oid = c.connamespace
        WHERE n.nspname = current_schema()
          AND c.conname IN (
              'tickets_org_id_product_id_id_key',
              'tickets_org_id_project_id_id_key',
              'execution_runs_org_id_project_id_ticket_id_id_key',
              'product_policy_environments_product_id_fkey'
          )
        ORDER BY c.conname
        "#,
    )
    .fetch_all(&pool)
    .await
    .expect("query renamed secondary constraints");
    assert_eq!(
        migrated_constraints,
        vec![
            "execution_runs_org_id_project_id_ticket_id_id_key",
            "product_policy_environments_product_id_fkey",
            "tickets_org_id_product_id_id_key",
            "tickets_org_id_project_id_id_key",
        ]
    );

    pool.close().await;
    let _ = sqlx::query(&format!(r#"DROP SCHEMA IF EXISTS "{schema}" CASCADE"#))
        .execute(&admin_pool)
        .await;
    admin_pool.close().await;
}

#[tokio::test]
async fn migration_0010_backfills_first_class_products_and_enforces_fk_integrity() {
    let Some(url) = test_database_url() else {
        return;
    };

    let schema = format!("dispatch_mig0010_{:016x}", rand::random::<u64>());
    let admin_pool = PgPoolOptions::new()
        .max_connections(2)
        .acquire_timeout(Duration::from_secs(10))
        .connect(&url)
        .await
        .expect("connect admin pool");

    sqlx::query(&format!(r#"CREATE SCHEMA "{schema}""#))
        .execute(&admin_pool)
        .await
        .expect("create isolated schema for migration 0010 test");

    let search_path_sql = format!(r#"SET search_path TO "{schema}""#);
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .acquire_timeout(Duration::from_secs(10))
        .after_connect(move |conn, _meta| {
            let stmt = search_path_sql.clone();
            Box::pin(async move {
                sqlx::query(&stmt).execute(conn).await?;
                Ok(())
            })
        })
        .connect(&url)
        .await
        .expect("connect isolated schema pool");

    // Apply pre-0010 migrations 0001..=0009 in exact order.
    let pre_migrations = [
        include_str!("../migrations/0001_initial_schema.sql"),
        include_str!("../migrations/0002_review_record_dismissals.sql"),
        include_str!("../migrations/0003_linear_sync_state.sql"),
        include_str!("../migrations/0004_linear_agent_identities.sql"),
        include_str!("../migrations/0005_runtime_sessions.sql"),
        include_str!("../migrations/0006_drop_hermes_runtime.sql"),
        include_str!("../migrations/0007_saved_views.sql"),
        include_str!("../migrations/0008_workspace_extensions.sql"),
        include_str!("../migrations/0009_rename_products_and_projects.sql"),
    ];
    for (idx, sql) in pre_migrations.iter().enumerate() {
        let mut tx = pool.begin().await.expect("begin pre-0010 migration tx");
        sqlx::raw_sql(sql)
            .execute(&mut *tx)
            .await
            .unwrap_or_else(|err| panic!("pre-0010 migration {:04} failed: {err}", idx + 1));
        tx.commit().await.expect("commit pre-0010 migration tx");
    }

    // Seed two organizations and tricky pre-0010 `product_policies` rows (including slug
    // collisions, explicit `-2` natural slug collision, punctuation-only IDs, mixed case, and
    // cross-org matching slugs).
    sqlx::query(
        r#"
        INSERT INTO organizations (id, name, slug)
        VALUES
            ('org_mig10_a', 'Alpha Corp', 'alpha-mig10'),
            ('org_mig10_b', 'Beta Corp', 'beta-mig10')
        "#,
    )
    .execute(&pool)
    .await
    .expect("seed orgs");

    sqlx::query(
        r#"
        INSERT INTO teams (id, org_id, name, team_key)
        VALUES ('team_mig10', 'org_mig10_a', 'Core', 'CORE')
        "#,
    )
    .execute(&pool)
    .await
    .expect("seed team");

    sqlx::query(
        r#"
        INSERT INTO agents (id, org_id, team_id, name, role, runtime_kind, status)
        VALUES ('agent_mig10', 'org_mig10_a', 'team_mig10', 'Worker', 'eng', 'codex', 'active')
        "#,
    )
    .execute(&pool)
    .await
    .expect("seed agent");

    sqlx::query(
        r#"
        INSERT INTO product_policies (
            product_id, org_id, allowed_repositories, allowed_actions,
            stall_timeout_secs, soft_checkpoint_secs, hard_ceiling_secs,
            max_active_secs, max_attempts, max_review_rounds
        )
        VALUES
            ('prod_dispatch',   'org_mig10_a', ARRAY['acme/dispatch'], ARRAY['read_repo'], 300, 1800, 3600, 7200, 10, 4),
            ('prod-dispatch',   'org_mig10_a', ARRAY['acme/dispatch-alt'], ARRAY['read_repo'], 300, 1800, 3600, 7200, 10, 4),
            ('prod_dispatch-2', 'org_mig10_a', ARRAY['acme/dispatch-v2'], ARRAY['read_repo'], 300, 1800, 3600, 7200, 10, 4),
            ('___',             'org_mig10_a', ARRAY[]::TEXT[], ARRAY['read_repo'], 300, 1800, 3600, 7200, 10, 4),
            ('---',             'org_mig10_a', ARRAY[]::TEXT[], ARRAY['read_repo'], 300, 1800, 3600, 7200, 10, 4),
            ('FOO.Bar_Baz',     'org_mig10_a', ARRAY['acme/foo'], ARRAY['read_repo'], 300, 1800, 3600, 7200, 10, 4),
            ('prod_long_collision_prefix_0123456789_0123456789_0123456789_0123456789_0123456789_0123456789_0123456789_0123456789_alpha',
                                'org_mig10_a', ARRAY['acme/long-a'], ARRAY['read_repo'], 300, 1800, 3600, 7200, 10, 4),
            ('prod_long_collision_prefix_0123456789_0123456789_0123456789_0123456789_0123456789_0123456789_0123456789_0123456789_bravo',
                                'org_mig10_a', ARRAY['acme/long-b'], ARRAY['read_repo'], 300, 1800, 3600, 7200, 10, 4),
            ('prod_beta_dispatch', 'org_mig10_b', ARRAY['beta/dispatch'], ARRAY['read_repo'], 300, 1800, 3600, 7200, 10, 4),
            ('dispatch',        'org_mig10_b', ARRAY['beta/web'], ARRAY['read_repo'], 300, 1800, 3600, 7200, 10, 4)
        "#,
    )
    .execute(&pool)
    .await
    .expect("seed tricky product_policies rows");

    sqlx::query(
        r#"
        INSERT INTO projects (id, org_id, product_id, title, description, status)
        VALUES ('proj_mig10', 'org_mig10_a', 'prod_dispatch', 'Active Initiative', 'Runs live work', 'active')
        "#,
    )
    .execute(&pool)
    .await
    .expect("seed project");

    sqlx::query(
        r#"
        INSERT INTO tickets (id, org_id, product_id, project_id, title, description, kind, stage)
        VALUES ('tkt_mig10', 'org_mig10_a', 'prod_dispatch', 'proj_mig10', 'Running task', 'desc', 'code', 'in_progress')
        "#,
    )
    .execute(&pool)
    .await
    .expect("seed ticket");

    sqlx::query(
        r#"
        INSERT INTO execution_runs (id, org_id, project_id, ticket_id, agent_id, outcome)
        VALUES ('exec_mig10', 'org_mig10_a', 'proj_mig10', 'tkt_mig10', 'agent_mig10', 'running')
        "#,
    )
    .execute(&pool)
    .await
    .expect("seed running execution");

    // Apply migration 0010 transactionally against the populated pre-0010 schema.
    let mut tx = pool.begin().await.expect("begin migration 0010 tx");
    sqlx::raw_sql(include_str!("../migrations/0010_first_class_products.sql"))
        .execute(&mut *tx)
        .await
        .expect("migration 0010 must succeed against populated tricky product_policies data");
    tx.commit().await.expect("commit migration 0010 tx");

    let repos = Repositories::new(pool.clone());
    let org_a = OrgId::new("org_mig10_a").unwrap();
    let org_b = OrgId::new("org_mig10_b").unwrap();

    // 1. All 8 org_a (including >110-char slug collision pair) and 2 org_b products were backfilled
    //    with valid non-empty names and unique <=128-byte slugs.
    let products_a = repos
        .policy()
        .list_products_for_org(&org_a)
        .await
        .expect("list_products_for_org org_a");
    assert_eq!(products_a.len(), 8);
    let slugs_a: std::collections::HashSet<&str> =
        products_a.iter().map(|p| p.product.slug()).collect();
    assert_eq!(slugs_a.len(), 8, "all org_a slugs must be unique");
    assert!(
        products_a.iter().all(|p| p.product.slug().len() <= 128),
        "all backfilled slugs must respect the 128-byte length ceiling"
    );

    let prod_dispatch = products_a
        .iter()
        .find(|p| p.product.id().as_str() == "prod_dispatch")
        .expect("prod_dispatch backfilled");
    assert_eq!(prod_dispatch.product.name(), "Dispatch");
    assert_eq!(prod_dispatch.product.status(), ProductStatus::Active);

    let prod_foo = products_a
        .iter()
        .find(|p| p.product.id().as_str() == "FOO.Bar_Baz")
        .expect("FOO.Bar_Baz backfilled");
    assert_eq!(prod_foo.product.name(), "Foo Bar Baz");
    assert_eq!(prod_foo.product.slug(), "foo-bar-baz");

    let products_b = repos
        .policy()
        .list_products_for_org(&org_b)
        .await
        .expect("list_products_for_org org_b");
    assert_eq!(products_b.len(), 2);
    // Both org_a and org_b can independently hold the slug `dispatch`!
    assert!(products_a.iter().any(|p| p.product.slug() == "dispatch"));
    assert!(products_b.iter().any(|p| p.product.slug() == "dispatch"));

    // 2. Composite FK prevents orphaned or cross-org `product_policies` rows (SQLSTATE 23503).
    let fk_err = sqlx::query(
        r#"
        INSERT INTO product_policies (
            product_id, org_id, allowed_repositories, allowed_actions,
            stall_timeout_secs, soft_checkpoint_secs, hard_ceiling_secs,
            max_active_secs, max_attempts, max_review_rounds
        )
        VALUES ('prod_missing', 'org_mig10_a', ARRAY[]::TEXT[], ARRAY[]::TEXT[], 300, 1800, 3600, 7200, 10, 4)
        "#,
    )
    .execute(&pool)
    .await
    .expect_err("composite FK must reject orphaned product_policies row");
    assert_eq!(
        fk_err.as_database_error().and_then(|e| e.code()).as_deref(),
        Some("23503")
    );

    let cross_org_fk_err = sqlx::query(
        r#"
        INSERT INTO product_policies (
            product_id, org_id, allowed_repositories, allowed_actions,
            stall_timeout_secs, soft_checkpoint_secs, hard_ceiling_secs,
            max_active_secs, max_attempts, max_review_rounds
        )
        VALUES ('prod_dispatch', 'org_mig10_b', ARRAY[]::TEXT[], ARRAY[]::TEXT[], 300, 1800, 3600, 7200, 10, 4)
        "#,
    )
    .execute(&pool)
    .await
    .expect_err("composite FK/PK must reject cross-org product_policies row");
    assert!(matches!(
        cross_org_fk_err
            .as_database_error()
            .and_then(|e| e.code())
            .as_deref(),
        Some("23503" | "23505")
    ));

    // 3. Per-org unique slug index rejects duplicate slug in same org while allowing same slug in org_b.
    let website_a_id = ProductId::new("prod_website_a").unwrap();
    let website_b_id = ProductId::new("prod_website_b").unwrap();
    let website_a = Product::new(
        website_a_id.clone(),
        org_a.clone(),
        "Website",
        "website",
        "Primary marketing site",
        ProductStatus::Active,
    )
    .unwrap();
    let website_b = Product::new(
        website_b_id.clone(),
        org_b.clone(),
        "Website",
        "website",
        "Beta marketing site",
        ProductStatus::Active,
    )
    .unwrap();
    repos
        .policy()
        .create_product_with_policy(
            &website_a,
            &ProductPolicy::new(org_a.clone(), website_a_id.clone(), PolicyScope::default()),
            &[],
        )
        .await
        .expect("create website in org_a");
    repos
        .policy()
        .create_product_with_policy(
            &website_b,
            &ProductPolicy::new(org_b.clone(), website_b_id.clone(), PolicyScope::default()),
            &[],
        )
        .await
        .expect("create website with same slug in org_b");

    let dup_slug = Product::new(
        ProductId::new("prod_website_dup").unwrap(),
        org_a.clone(),
        "Website Duplicate",
        "website",
        "",
        ProductStatus::Active,
    )
    .unwrap();
    assert!(matches!(
        repos
            .policy()
            .create_product_with_policy(
                &dup_slug,
                &ProductPolicy::new(org_a.clone(), dup_slug.id().clone(), PolicyScope::default()),
                &[],
            )
            .await,
        Err(DbError::Conflict(_))
    ));

    // 4. PostgresOwnerBackend enforces archive guard against active executions and rejects
    // new projects/tickets/routines/policy edits while archived.
    let backend = dispatch_server::owner::PostgresOwnerBackend::new(repos.clone());
    use dispatch_server::owner::backend::{OwnerBackend, ProductMutation, ProductPolicyMutation};

    let prod_dispatch_id = ProductId::new("prod_dispatch").unwrap();
    let archive_blocked = backend
        .mutate_product(
            &org_a,
            &prod_dispatch_id,
            &ProductMutation {
                status: Some(ProductStatus::Archived),
                ..Default::default()
            },
        )
        .await;
    assert!(
        matches!(
            archive_blocked,
            Err(dispatch_server::owner::OwnerError::Conflict(_))
        ),
        "archiving product with running execution must fail with 409 Conflict"
    );

    // Archiving `website_a` (no active executions) succeeds, then blocks policy/project/routine creation.
    let archived = backend
        .mutate_product(
            &org_a,
            &website_a_id,
            &ProductMutation {
                name: Some("Website Legacy".to_string()),
                description: Some("Archived legacy site".to_string()),
                status: Some(ProductStatus::Archived),
            },
        )
        .await
        .expect("archive idle product")
        .expect("product exists");
    assert_eq!(archived.product.status(), ProductStatus::Archived);
    assert_eq!(archived.product.name(), "Website Legacy");

    assert!(matches!(
        backend
            .mutate_product_policy(
                &org_a,
                &website_a_id,
                &ProductPolicyMutation {
                    allowed_repositories: Some(
                        [RepoIdentifier::parse("acme/web").unwrap()]
                            .into_iter()
                            .collect()
                    ),
                    ..Default::default()
                },
            )
            .await,
        Err(dispatch_server::owner::OwnerError::Conflict(_))
    ));

    // 5. Post-archive execution & worker child-ticket bypass guards:
    //    Seed a project + root ticket under `website_a_id` while briefly active, then re-archive
    //    and verify BOTH `WorkRepository::insert_execution_run(Running)` AND
    //    `PostgresWorkerBackend::create_child_ticket(..., None, None)` fail closed!
    backend
        .mutate_product(
            &org_a,
            &website_a_id,
            &ProductMutation {
                status: Some(ProductStatus::Active),
                ..Default::default()
            },
        )
        .await
        .expect("unarchive website_a")
        .expect("product exists");

    let website_proj_id = ProjectId::new("proj_website_archive_guard").unwrap();
    let website_root_ticket_id = TicketId::new("tkt_website_root").unwrap();
    let now = Utc::now();
    repos
        .work()
        .create_project(&ProjectRecord {
            id: website_proj_id.clone(),
            org_id: org_a.clone(),
            product_id: website_a_id.clone(),
            title: "Website Archive Guard Project".into(),
            description: String::new(),
            status: ProjectStatus::Active,
            usage: ProjectUsage::default(),
            created_at: now,
            updated_at: now,
        })
        .await
        .expect("create project under active website_a");
    repos
        .work()
        .create_ticket(&TicketRecord {
            id: website_root_ticket_id.clone(),
            org_id: org_a.clone(),
            product_id: website_a_id.clone(),
            project_id: website_proj_id.clone(),
            parent_ticket_id: None,
            assigned_agent_id: None,
            linear_issue_id: None,
            title: "Root task before archive".into(),
            description: String::new(),
            workflow: TicketWorkflow::new(TicketStage::Ready).unwrap(),
            created_at: now,
            updated_at: now,
        })
        .await
        .expect("create root ticket under active website_a");

    // Seed an enabled routine under active `website_a_id` so we can verify defensive pause-only
    // semantics once the product is re-archived.
    let website_routine_id = "rtn_website_archive_guard";
    repos
        .work()
        .create_routine(&RoutineRecord {
            id: website_routine_id.into(),
            org_id: org_a.clone(),
            product_id: website_a_id.clone(),
            project_id: Some(website_proj_id.clone()),
            assigned_agent_id: None,
            name: "Website Nightly Check".into(),
            schedule_cron: "0 3 * * *".into(),
            prompt_template: "Verify links".into(),
            enabled: true,
            last_run_at: None,
            next_run_at: None,
            created_at: now,
            updated_at: now,
        })
        .await
        .expect("create routine under active website_a");

    // Re-archive `website_a_id` (no active executions).
    backend
        .mutate_product(
            &org_a,
            &website_a_id,
            &ProductMutation {
                status: Some(ProductStatus::Archived),
                ..Default::default()
            },
        )
        .await
        .expect("re-archive website_a")
        .expect("product exists");

    // 5a. `insert_execution_run` must reject starting a `Running` execution under an archived product.
    let agent_mig10 = AgentId::new("agent_mig10").unwrap();
    let blocked_exec = ExecutionRecord::from_persisted(
        ExecutionId::new("exec_blocked_archived_prod").unwrap(),
        org_a.clone(),
        website_proj_id.clone(),
        website_root_ticket_id.clone(),
        Vec::new(),
        agent_mig10,
        None,
        ExecutionOutcome::Running,
        None,
        None,
        None,
    )
    .unwrap();
    assert!(
        matches!(
            repos.work().insert_execution_run(&blocked_exec).await,
            Err(DbError::Conflict(_))
        ),
        "insert_execution_run must reject Running execution under an archived product"
    );

    // 5b. `PostgresWorkerBackend::create_child_ticket(..., None, None)` must reject child-ticket
    //     creation under an archived product even when no narrowed subtask scopes are passed.
    {
        use dispatch_server::worker::{PostgresWorkerBackend, WorkerBackend, WorkerError};
        let pg_worker = PostgresWorkerBackend::new(repos.clone());
        let blocked_child = TicketRecord {
            id: TicketId::new("tkt_website_child_blocked").unwrap(),
            org_id: org_a.clone(),
            product_id: website_a_id.clone(),
            project_id: website_proj_id.clone(),
            parent_ticket_id: Some(website_root_ticket_id.clone()),
            assigned_agent_id: None,
            linear_issue_id: None,
            title: "Child under archived product".into(),
            description: String::new(),
            workflow: TicketWorkflow::new(TicketStage::Ready).unwrap(),
            created_at: now,
            updated_at: now,
        };
        assert!(
            matches!(
                pg_worker
                    .create_child_ticket(&blocked_child, None, None)
                    .await,
                Err(WorkerError::ScopeViolation(_))
            ),
            "create_child_ticket(..., None, None) must reject archived products"
        );

        // 5b2. `PostgresWorkerBackend::create_decision_card_and_question` locks `products FOR SHARE`
        //      and rejects inserting worker decision cards/questions under an archived product.
        let worker_blocked_card = DecisionCard::new(
            DecisionCardId::new("card_pg_worker_archived_guard").unwrap(),
            org_a.clone(),
            website_a_id.clone(),
            "Worker card on archived product",
            DecisionCardKind::ClarificationQuestion {
                question: "Should worker question fail?".into(),
                options: vec!["Yes".into()],
            },
        )
        .unwrap();
        let worker_blocked_question = PendingQuestionRecord {
            id: "q_pg_worker_archived_guard".into(),
            org_id: org_a.clone(),
            product_id: website_a_id.clone(),
            project_id: Some(website_proj_id.clone()),
            ticket_id: Some(website_root_ticket_id.clone()),
            execution_id: None,
            decision_card_id: Some(worker_blocked_card.id().clone()),
            asked_by: None,
            question: "Should worker question fail?".into(),
            options: vec!["Yes".into()],
            status: PendingQuestionStatus::Pending,
            answer: None,
            answered_by: None,
            answered_at: None,
            created_at: now,
            updated_at: now,
        };
        assert!(
            matches!(
                pg_worker
                    .create_decision_card_and_question(
                        &worker_blocked_card,
                        &worker_blocked_question
                    )
                    .await,
                Err(WorkerError::ScopeViolation(_))
            ),
            "create_decision_card_and_question must reject archived products"
        );
    }

    // 5c. `PostgresOwnerBackend::create_decision_card_with_metadata` locks `products FOR SHARE`
    //     and rejects inserting decision cards under an archived product.
    let blocked_card = DecisionCard::new(
        DecisionCardId::new("card_pg_archived_guard").unwrap(),
        org_a.clone(),
        website_a_id.clone(),
        "Blocked card on archived product",
        DecisionCardKind::ClarificationQuestion {
            question: "Should this fail?".into(),
            options: vec!["Yes".into()],
        },
    )
    .unwrap();
    assert!(
        matches!(
            backend
                .create_decision_card_with_metadata(&blocked_card, &serde_json::json!({}))
                .await,
            Err(dispatch_server::owner::OwnerError::Conflict(_))
        ),
        "create_decision_card_with_metadata must reject archived products"
    );

    // 5d. `PostgresOwnerBackend::mutate_routine` permits defensive pause-only (`enabled: false`
    //     with no other fields) under an archived product, while rejecting `enabled: true` and
    //     any multi-field/non-pause mutation with `OwnerError::Conflict`.
    {
        use dispatch_server::owner::backend::RoutineMutation;
        assert!(
            backend
                .mutate_routine(
                    &org_a,
                    website_routine_id,
                    &RoutineMutation {
                        enabled: Some(false),
                        ..Default::default()
                    },
                )
                .await
                .expect("defensive routine pause must succeed under archived product"),
            "routine row should exist and be paused"
        );
        assert!(
            matches!(
                backend
                    .mutate_routine(
                        &org_a,
                        website_routine_id,
                        &RoutineMutation {
                            enabled: Some(true),
                            ..Default::default()
                        },
                    )
                    .await,
                Err(dispatch_server::owner::OwnerError::Conflict(_))
            ),
            "re-enabling a routine under an archived product must fail with 409 Conflict"
        );
        assert!(
            matches!(
                backend
                    .mutate_routine(
                        &org_a,
                        website_routine_id,
                        &RoutineMutation {
                            enabled: Some(false),
                            name: Some("Cannot edit while pausing".into()),
                            ..Default::default()
                        },
                    )
                    .await,
                Err(dispatch_server::owner::OwnerError::Conflict(_))
            ),
            "multi-field routine edit under an archived product must fail with 409 Conflict"
        );
    }

    pool.close().await;
    let _ = sqlx::query(&format!(r#"DROP SCHEMA IF EXISTS "{schema}" CASCADE"#))
        .execute(&admin_pool)
        .await;
    admin_pool.close().await;
}

#[tokio::test]
async fn migration_0011_agent_chat_sessions_enforces_schema_fks_seq_ordering_and_archived_product_guard()
 {
    let Some(db) = TestDb::setup().await else {
        return;
    };

    let repos = Repositories::new(db.pool.clone());
    let backend = dispatch_server::owner::PostgresOwnerBackend::new(repos.clone());

    use dispatch_core::{
        ChatMessageId, ChatMessageRole, ChatMessageStatus, ChatScopeKind, ChatSessionId,
        ChatSessionStatus,
    };
    use dispatch_server::owner::backend::{
        AppendChatMessageInput, ChatSessionMutation, NewChatSessionInput, OwnerBackend,
        ProductMutation,
    };

    // Seed two isolated organizations, teams, agents (active + disabled), products, projects, tickets.
    let org_a = OrgId::new("org_chat_a").unwrap();
    let org_b = OrgId::new("org_chat_b").unwrap();
    let team_a = TeamId::new("team_chat_a").unwrap();
    let team_b = TeamId::new("team_chat_b").unwrap();
    let agent_a = AgentId::new("agent_chat_a").unwrap();
    let agent_disabled = AgentId::new("agent_chat_disabled").unwrap();
    let agent_b = AgentId::new("agent_chat_b").unwrap();

    repos
        .roster()
        .create_organization(&Organization::new(org_a.clone(), "Chat Org A", "chat-org-a").unwrap())
        .await
        .unwrap();
    repos
        .roster()
        .create_organization(&Organization::new(org_b.clone(), "Chat Org B", "chat-org-b").unwrap())
        .await
        .unwrap();
    repos
        .roster()
        .create_team(&Team::new(team_a.clone(), org_a.clone(), "Core", "CORE").unwrap())
        .await
        .unwrap();
    repos
        .roster()
        .create_team(&Team::new(team_b.clone(), org_b.clone(), "Beta", "BETA").unwrap())
        .await
        .unwrap();
    repos
        .roster()
        .create_agent(
            &Agent::new(
                agent_a.clone(),
                org_a.clone(),
                team_a.clone(),
                "Atlas Engineer",
                "engineer",
                RuntimeKind::Codex,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    repos
        .roster()
        .create_agent(
            &Agent::new(
                agent_disabled.clone(),
                org_a.clone(),
                team_a.clone(),
                "Retired Runner",
                "engineer",
                RuntimeKind::Codex,
            )
            .unwrap()
            .with_status(AgentStatus::Disabled),
        )
        .await
        .unwrap();
    repos
        .roster()
        .create_agent(
            &Agent::new(
                agent_b.clone(),
                org_b.clone(),
                team_b.clone(),
                "Beta Engineer",
                "engineer",
                RuntimeKind::Antigravity,
            )
            .unwrap(),
        )
        .await
        .unwrap();

    let prod_a = ProductId::new("prod_chat_a").unwrap();
    let prod_a2 = ProductId::new("prod_chat_a2").unwrap();
    let prod_b = ProductId::new("prod_chat_b").unwrap();
    for (org, pid, name, slug) in [
        (&org_a, &prod_a, "Alpha Core", "alpha-core"),
        (&org_a, &prod_a2, "Alpha Docs", "alpha-docs"),
        (&org_b, &prod_b, "Beta Core", "beta-core"),
    ] {
        let product = Product::new(
            pid.clone(),
            org.clone(),
            name,
            slug,
            "desc",
            ProductStatus::Active,
        )
        .unwrap();
        let policy = ProductPolicy {
            org_id: org.clone(),
            product_id: pid.clone(),
            scope: PolicyScope::new(
                [RepoIdentifier::parse("acme/core").unwrap()],
                [TargetEnvironment::new("staging", EnvironmentTier::Staging).unwrap()],
                [ActionType::ReadRepo],
            )
            .unwrap(),
            execution_guardrails: ExecutionGuardrails::default(),
            project_guardrails: ProjectGuardrails::default(),
        };
        repos
            .policy()
            .create_product_with_policy(&product, &policy, &[])
            .await
            .unwrap();
    }

    let now = Utc::now();
    let proj_a = ProjectId::new("proj_chat_a").unwrap();
    repos
        .work()
        .create_project(&ProjectRecord {
            id: proj_a.clone(),
            org_id: org_a.clone(),
            product_id: prod_a.clone(),
            title: "Ship Chat".into(),
            description: "Interactive chat sessions".into(),
            status: ProjectStatus::Active,
            usage: ProjectUsage::default(),
            created_at: now,
            updated_at: now,
        })
        .await
        .unwrap();

    let tkt_a = TicketId::new("tkt_chat_a").unwrap();
    repos
        .work()
        .create_ticket(&TicketRecord {
            id: tkt_a.clone(),
            org_id: org_a.clone(),
            product_id: prod_a.clone(),
            project_id: proj_a.clone(),
            parent_ticket_id: None,
            assigned_agent_id: Some(agent_a.clone()),
            linear_issue_id: None,
            title: "Add chat migration".into(),
            description: "Create 0011 migration".into(),
            workflow: TicketWorkflow::new_with_kind(TicketStage::Ready, TicketKind::Code).unwrap(),
            created_at: now,
            updated_at: now,
        })
        .await
        .unwrap();

    // 1. SQL CHECK constraint rejects mismatched scope_kind / entity columns (23514).
    let bad_scope_err = sqlx::query(
        r#"
        INSERT INTO agent_chat_sessions (id, org_id, agent_id, scope_kind, product_id, title)
        VALUES ('chat_bad_scope', $1, $2, 'workspace', $3, 'Invalid workspace with product')
        "#,
    )
    .bind(org_a.as_str())
    .bind(agent_a.as_str())
    .bind(prod_a.as_str())
    .execute(&db.pool)
    .await
    .expect_err("workspace scope with product_id must violate CHECK constraint");
    assert_eq!(
        bad_scope_err
            .as_database_error()
            .and_then(|e| e.code())
            .as_deref(),
        Some("23514")
    );

    // 2. Composite org-scoped FKs reject cross-org agent and mismatched product/project hierarchy (23503).
    let cross_org_agent_err = sqlx::query(
        r#"
        INSERT INTO agent_chat_sessions (id, org_id, agent_id, scope_kind, title)
        VALUES ('chat_cross_org', $1, $2, 'workspace', 'Cross-org agent')
        "#,
    )
    .bind(org_a.as_str())
    .bind(agent_b.as_str())
    .execute(&db.pool)
    .await
    .expect_err("cross-org agent_id must violate composite FK");
    assert_eq!(
        cross_org_agent_err
            .as_database_error()
            .and_then(|e| e.code())
            .as_deref(),
        Some("23503")
    );

    let bad_hierarchy_err = sqlx::query(
        r#"
        INSERT INTO agent_chat_sessions (id, org_id, agent_id, scope_kind, product_id, project_id, title)
        VALUES ('chat_bad_hier', $1, $2, 'project', $3, $4, 'Mismatched product/project')
        "#,
    )
    .bind(org_a.as_str())
    .bind(agent_a.as_str())
    .bind(prod_a2.as_str())
    .bind(proj_a.as_str())
    .execute(&db.pool)
    .await
    .expect_err("project under wrong product must violate composite hierarchy FK");
    assert_eq!(
        bad_hierarchy_err
            .as_database_error()
            .and_then(|e| e.code())
            .as_deref(),
        Some("23503")
    );

    // 3. Backend rejects disabled agent and mismatched project/product or ticket/project hierarchy with 409 Conflict.
    assert!(matches!(
        backend
            .create_chat_session(&NewChatSessionInput {
                id: ChatSessionId::new("chat_disabled_agent").unwrap(),
                org_id: org_a.clone(),
                agent_id: agent_disabled.clone(),
                scope_kind: ChatScopeKind::Workspace,
                product_id: None,
                project_id: None,
                ticket_id: None,
                title: "Cannot talk to disabled".into(),
                pinned: false,
                repository: None,
                base_ref: None,
                autonomy_override: None,
            })
            .await,
        Err(dispatch_server::owner::OwnerError::Conflict(_))
    ));
    assert!(matches!(
        backend
            .create_chat_session(&NewChatSessionInput {
                id: ChatSessionId::new("chat_bad_proj_hier").unwrap(),
                org_id: org_a.clone(),
                agent_id: agent_a.clone(),
                scope_kind: ChatScopeKind::Project,
                product_id: Some(prod_a2.clone()),
                project_id: Some(proj_a.clone()),
                ticket_id: None,
                title: "Mismatched project/product".into(),
                pinned: false,
                repository: None,
                base_ref: None,
                autonomy_override: None,
            })
            .await,
        Err(dispatch_server::owner::OwnerError::Conflict(_))
    ));
    assert!(matches!(
        backend
            .create_chat_session(&NewChatSessionInput {
                id: ChatSessionId::new("chat_bad_tkt_hier").unwrap(),
                org_id: org_a.clone(),
                agent_id: agent_a.clone(),
                scope_kind: ChatScopeKind::Ticket,
                product_id: Some(prod_a2.clone()),
                project_id: Some(proj_a.clone()),
                ticket_id: Some(tkt_a.clone()),
                title: "Mismatched ticket hierarchy".into(),
                pinned: false,
                repository: None,
                base_ref: None,
                autonomy_override: None,
            })
            .await,
        Err(dispatch_server::owner::OwnerError::Conflict(_))
    ));

    // 4. Create workspace, product (pinned), project, and ticket scoped sessions via PostgresOwnerBackend.
    let ws_id = ChatSessionId::new("chat_pg_ws").unwrap();
    let prod_chat_id = ChatSessionId::new("chat_pg_prod").unwrap();
    let proj_chat_id = ChatSessionId::new("chat_pg_proj").unwrap();
    let tkt_chat_id = ChatSessionId::new("chat_pg_tkt").unwrap();

    backend
        .create_chat_session(&NewChatSessionInput {
            id: ws_id.clone(),
            org_id: org_a.clone(),
            agent_id: agent_a.clone(),
            scope_kind: ChatScopeKind::Workspace,
            product_id: None,
            project_id: None,
            ticket_id: None,
            title: "General Ops".into(),
            pinned: false,
            repository: None,
            base_ref: None,
            autonomy_override: None,
        })
        .await
        .expect("create workspace chat");

    backend
        .create_chat_session(&NewChatSessionInput {
            id: prod_chat_id.clone(),
            org_id: org_a.clone(),
            agent_id: agent_a.clone(),
            scope_kind: ChatScopeKind::Product,
            product_id: Some(prod_a.clone()),
            project_id: None,
            ticket_id: None,
            title: "Alpha Core Architecture".into(),
            pinned: true,
            repository: None,
            base_ref: None,
            autonomy_override: None,
        })
        .await
        .expect("create pinned product chat");

    backend
        .create_chat_session(&NewChatSessionInput {
            id: proj_chat_id.clone(),
            org_id: org_a.clone(),
            agent_id: agent_a.clone(),
            scope_kind: ChatScopeKind::Project,
            product_id: Some(prod_a.clone()),
            project_id: Some(proj_a.clone()),
            ticket_id: None,
            title: "Ship Chat Plan".into(),
            pinned: false,
            repository: None,
            base_ref: None,
            autonomy_override: None,
        })
        .await
        .expect("create project chat");

    backend
        .create_chat_session(&NewChatSessionInput {
            id: tkt_chat_id.clone(),
            org_id: org_a.clone(),
            agent_id: agent_a.clone(),
            scope_kind: ChatScopeKind::Ticket,
            product_id: Some(prod_a.clone()),
            project_id: Some(proj_a.clone()),
            ticket_id: Some(tkt_a.clone()),
            title: "Migration Review".into(),
            pinned: false,
            repository: None,
            base_ref: None,
            autonomy_override: None,
        })
        .await
        .expect("create ticket chat");

    // 5. Monotonic seq allocation and UNIQUE (session_id, seq) enforcement.
    let (sess_1, msg_1) = backend
        .append_owner_chat_message(&AppendChatMessageInput {
            id: ChatMessageId::new("cmsg_pg_1").unwrap(),
            org_id: org_a.clone(),
            session_id: prod_chat_id.clone(),
            role: ChatMessageRole::Owner,
            content: "Summarize Alpha Core priorities.".into(),
            model: None,
            status: ChatMessageStatus::Completed,
        })
        .await
        .expect("append owner msg 1");
    assert_eq!(msg_1.seq, 1);
    assert_eq!(sess_1.message_count, 1);
    assert_eq!(
        sess_1.last_message_preview.as_deref(),
        Some("Summarize Alpha Core priorities.")
    );

    let (sess_2, msg_2) = backend
        .append_agent_chat_reply(&AppendChatMessageInput {
            id: ChatMessageId::new("cmsg_pg_2").unwrap(),
            org_id: org_a.clone(),
            session_id: prod_chat_id.clone(),
            role: ChatMessageRole::Agent,
            content: "Alpha Core has 1 active project and 1 code ticket.".into(),
            model: Some("codex-test".into()),
            status: ChatMessageStatus::Completed,
        })
        .await
        .expect("append agent reply 2");
    assert_eq!(msg_2.seq, 2);
    assert_eq!(sess_2.message_count, 2);
    assert_eq!(
        sess_2.last_message_preview.as_deref(),
        Some("Alpha Core has 1 active project and 1 code ticket.")
    );

    // Duplicate (session_id, seq) fails at Postgres UNIQUE constraint (23505).
    let dup_seq_err = sqlx::query(
        r#"
        INSERT INTO agent_chat_messages (id, org_id, session_id, seq, role, content, status)
        VALUES ('cmsg_dup_seq', $1, $2, 1, 'owner', 'Duplicate seq', 'completed')
        "#,
    )
    .bind(org_a.as_str())
    .bind(prod_chat_id.as_str())
    .execute(&db.pool)
    .await
    .expect_err("duplicate (session_id, seq) must fail with 23505");
    assert_eq!(
        dup_seq_err
            .as_database_error()
            .and_then(|e| e.code())
            .as_deref(),
        Some("23505")
    );

    // 6. Pinned-first ordering and cross-org isolation.
    let listed_a = backend.list_chat_sessions_for_org(&org_a).await.unwrap();
    assert_eq!(listed_a.len(), 4);
    assert_eq!(
        listed_a[0].id, prod_chat_id,
        "pinned session must sort first"
    );

    let listed_b = backend.list_chat_sessions_for_org(&org_b).await.unwrap();
    assert!(listed_b.is_empty(), "org_b must not see org_a sessions");
    assert!(
        backend
            .get_chat_session(&org_b, &prod_chat_id)
            .await
            .unwrap()
            .is_none()
    );

    // 7. Archive parent product `prod_a` -> verifies `products FOR SHARE` archived-product guard,
    //    transcript readability, and defensive archive-only update!
    backend
        .mutate_product(
            &org_a,
            &prod_a,
            &ProductMutation {
                status: Some(ProductStatus::Archived),
                ..Default::default()
            },
        )
        .await
        .expect("archive prod_a");

    // Transcript remains readable.
    assert!(
        backend
            .get_chat_session(&org_a, &prod_chat_id)
            .await
            .unwrap()
            .is_some()
    );
    let msgs = backend
        .list_chat_messages_for_session(&org_a, &prod_chat_id)
        .await
        .unwrap();
    assert_eq!(msgs.len(), 2);
    assert_eq!(msgs[0].seq, 1);
    assert_eq!(msgs[1].seq, 2);

    // Creating new session under archived product -> Conflict.
    assert!(matches!(
        backend
            .create_chat_session(&NewChatSessionInput {
                id: ChatSessionId::new("chat_under_archived_prod").unwrap(),
                org_id: org_a.clone(),
                agent_id: agent_a.clone(),
                scope_kind: ChatScopeKind::Product,
                product_id: Some(prod_a.clone()),
                project_id: None,
                ticket_id: None,
                title: "Blocked".into(),
                pinned: false,
                repository: None,
                base_ref: None,
                autonomy_override: None,
            })
            .await,
        Err(dispatch_server::owner::OwnerError::Conflict(_))
    ));

    // Posting new owner message under archived product -> Conflict.
    assert!(matches!(
        backend
            .append_owner_chat_message(&AppendChatMessageInput {
                id: ChatMessageId::new("cmsg_archived_prod").unwrap(),
                org_id: org_a.clone(),
                session_id: prod_chat_id.clone(),
                role: ChatMessageRole::Owner,
                content: "Should be rejected".into(),
                model: None,
                status: ChatMessageStatus::Completed,
            })
            .await,
        Err(dispatch_server::owner::OwnerError::Conflict(_))
    ));

    // Renaming or unpinning under archived product -> Conflict.
    assert!(matches!(
        backend
            .mutate_chat_session(
                &org_a,
                &prod_chat_id,
                &ChatSessionMutation {
                    title: Some("Renamed".into()),
                    ..Default::default()
                },
            )
            .await,
        Err(dispatch_server::owner::OwnerError::Conflict(_))
    ));
    assert!(matches!(
        backend
            .mutate_chat_session(
                &org_a,
                &prod_chat_id,
                &ChatSessionMutation {
                    status: Some(ChatSessionStatus::Archived),
                    pinned: Some(false),
                    title: None,
                    ..Default::default()
                },
            )
            .await,
        Err(dispatch_server::owner::OwnerError::Conflict(_))
    ));

    // Defensive archive-only update (`status: Archived` alone) succeeds!
    let archived_sess = backend
        .mutate_chat_session(
            &org_a,
            &prod_chat_id,
            &ChatSessionMutation {
                status: Some(ChatSessionStatus::Archived),
                ..Default::default()
            },
        )
        .await
        .expect("defensive archive-only update must succeed")
        .expect("session exists");
    assert_eq!(archived_sess.status, ChatSessionStatus::Archived);

    // Unarchiving under archived product -> Conflict.
    assert!(matches!(
        backend
            .mutate_chat_session(
                &org_a,
                &prod_chat_id,
                &ChatSessionMutation {
                    status: Some(ChatSessionStatus::Active),
                    ..Default::default()
                },
            )
            .await,
        Err(dispatch_server::owner::OwnerError::Conflict(_))
    ));

    // Archiving a workspace session blocks new messages with Conflict.
    backend
        .mutate_chat_session(
            &org_a,
            &ws_id,
            &ChatSessionMutation {
                status: Some(ChatSessionStatus::Archived),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        backend
            .append_owner_chat_message(&AppendChatMessageInput {
                id: ChatMessageId::new("cmsg_archived_sess").unwrap(),
                org_id: org_a.clone(),
                session_id: ws_id.clone(),
                role: ChatMessageRole::Owner,
                content: "Blocked on archived session".into(),
                model: None,
                status: ChatMessageStatus::Completed,
            })
            .await,
        Err(dispatch_server::owner::OwnerError::Conflict(_))
    ));

    // 8. Concurrent appends to the same active session serialize cleanly with contiguous 1..=N seq,
    //    and unpinned sessions sort by `last_message_at DESC`.
    let ws_a = ChatSessionId::new("chat_pg_unpinned_a").unwrap();
    let ws_b = ChatSessionId::new("chat_pg_unpinned_b").unwrap();
    for (sid, title) in [(&ws_a, "Unpinned A"), (&ws_b, "Unpinned B")] {
        backend
            .create_chat_session(&NewChatSessionInput {
                id: sid.clone(),
                org_id: org_a.clone(),
                agent_id: agent_a.clone(),
                scope_kind: ChatScopeKind::Workspace,
                product_id: None,
                project_id: None,
                ticket_id: None,
                title: title.into(),
                pinned: false,
                repository: None,
                base_ref: None,
                autonomy_override: None,
            })
            .await
            .unwrap();
    }
    let conc_in_1 = AppendChatMessageInput {
        id: ChatMessageId::new("cmsg_conc_1").unwrap(),
        org_id: org_a.clone(),
        session_id: ws_a.clone(),
        role: ChatMessageRole::Owner,
        content: "Concurrent 1".into(),
        model: None,
        status: ChatMessageStatus::Completed,
    };
    let conc_in_2 = AppendChatMessageInput {
        id: ChatMessageId::new("cmsg_conc_2").unwrap(),
        org_id: org_a.clone(),
        session_id: ws_a.clone(),
        role: ChatMessageRole::Owner,
        content: "Concurrent 2".into(),
        model: None,
        status: ChatMessageStatus::Completed,
    };
    let conc_in_3 = AppendChatMessageInput {
        id: ChatMessageId::new("cmsg_conc_3").unwrap(),
        org_id: org_a.clone(),
        session_id: ws_a.clone(),
        role: ChatMessageRole::Owner,
        content: "Concurrent 3".into(),
        model: None,
        status: ChatMessageStatus::Completed,
    };
    let conc_in_4 = AppendChatMessageInput {
        id: ChatMessageId::new("cmsg_conc_4").unwrap(),
        org_id: org_a.clone(),
        session_id: ws_a.clone(),
        role: ChatMessageRole::Owner,
        content: "Concurrent 4".into(),
        model: None,
        status: ChatMessageStatus::Completed,
    };
    let (r1, r2, r3, r4) = tokio::join!(
        backend.append_owner_chat_message(&conc_in_1),
        backend.append_owner_chat_message(&conc_in_2),
        backend.append_owner_chat_message(&conc_in_3),
        backend.append_owner_chat_message(&conc_in_4),
    );
    r1.expect("concurrent append 1");
    r2.expect("concurrent append 2");
    r3.expect("concurrent append 3");
    r4.expect("concurrent append 4");
    let conc_msgs = backend
        .list_chat_messages_for_session(&org_a, &ws_a)
        .await
        .unwrap();
    let seqs: Vec<i64> = conc_msgs.iter().map(|m| m.seq).collect();
    assert_eq!(
        seqs,
        vec![1, 2, 3, 4],
        "concurrent appends must yield contiguous seq 1..=4"
    );

    // Because `ws_a` received messages more recently than `ws_b`, `ws_a` must sort ahead of `ws_b`.
    tokio::time::sleep(Duration::from_millis(10)).await;
    backend
        .append_owner_chat_message(&AppendChatMessageInput {
            id: ChatMessageId::new("cmsg_ws_b_latest").unwrap(),
            org_id: org_a.clone(),
            session_id: ws_b.clone(),
            role: ChatMessageRole::Owner,
            content: "Newest unpinned message".into(),
            model: None,
            status: ChatMessageStatus::Completed,
        })
        .await
        .unwrap();
    let reordered = backend.list_chat_sessions_for_org(&org_a).await.unwrap();
    let pos_a = reordered.iter().position(|s| s.id == ws_a).unwrap();
    let pos_b = reordered.iter().position(|s| s.id == ws_b).unwrap();
    assert!(
        pos_b < pos_a,
        "unpinned session with newer last_message_at must sort first"
    );

    // 9. Disabling an agent AFTER session creation blocks subsequent owner messages with Conflict.
    repos
        .roster()
        .update_agent_status(&org_a, &agent_a, AgentStatus::Disabled)
        .await
        .expect("disable agent_a");
    assert!(matches!(
        backend
            .append_owner_chat_message(&AppendChatMessageInput {
                id: ChatMessageId::new("cmsg_after_disable").unwrap(),
                org_id: org_a.clone(),
                session_id: ws_b.clone(),
                role: ChatMessageRole::Owner,
                content: "Blocked after agent disabled".into(),
                model: None,
                status: ChatMessageStatus::Completed,
            })
            .await,
        Err(dispatch_server::owner::OwnerError::Conflict(_))
    ));

    db.cleanup().await;
}

#[tokio::test]
async fn live_chat_runtime_engine_migration_0012_turns_events_handles_and_guards() {
    use dispatch_core::{
        ChatAutonomyMode, ChatMessageId, ChatMessageRole, ChatMessageStatus, ChatScopeKind,
        ChatSessionId, ChatSessionStatus, ChatTurnId, ChatTurnMode, ChatTurnStatus,
    };
    use dispatch_server::owner::backend::{
        AgentChatRuntimeHandleRecord, AgentConfigMutation, AppendChatEventInput,
        AppendChatMessageInput, ChatSessionMutation, CompleteChatTurnInput, EnqueueChatTurnInput,
        NewChatSessionInput, OwnerBackend, ProductMutation,
    };
    use dispatch_server::owner::{OwnerError, PostgresOwnerBackend};

    let Some(db) = TestDb::setup().await else {
        return;
    };
    let repos = db.repos();
    let backend = PostgresOwnerBackend::new(repos.clone());

    let org_a = OrgId::new("org_lcr_a").unwrap();
    let org_b = OrgId::new("org_lcr_b").unwrap();
    let team_a = TeamId::new("team_lcr_a").unwrap();
    let team_b = TeamId::new("team_lcr_b").unwrap();
    let prod_a = ProductId::new("prod_lcr_a").unwrap();
    let agent_a = AgentId::new("agt_lcr_a").unwrap();
    let agent_b = AgentId::new("agt_lcr_b").unwrap();

    repos
        .roster()
        .create_organization(&Organization::new(org_a.clone(), "Live Chat A", "lcr-a").unwrap())
        .await
        .unwrap();
    repos
        .roster()
        .create_organization(&Organization::new(org_b.clone(), "Live Chat B", "lcr-b").unwrap())
        .await
        .unwrap();
    repos
        .roster()
        .create_team(&Team::new(team_a.clone(), org_a.clone(), "Core", "COR").unwrap())
        .await
        .unwrap();
    repos
        .roster()
        .create_team(&Team::new(team_b.clone(), org_b.clone(), "Ops", "OPS").unwrap())
        .await
        .unwrap();

    // 1. Agent hire-time `chat_autonomy_mode` round-trip, default, mutation, and CHECK constraint.
    backend
        .create_agent(
            &Agent::new(
                agent_a.clone(),
                org_a.clone(),
                team_a.clone(),
                "Builder A",
                "engineer",
                RuntimeKind::Codex,
            )
            .unwrap()
            .with_chat_autonomy_mode(ChatAutonomyMode::ApprovalRequired),
            None,
            None,
        )
        .await
        .expect("create agent_a");
    let created_agent_a = backend
        .get_agent(&org_a, &agent_a)
        .await
        .unwrap()
        .expect("agent_a persisted");
    assert_eq!(
        created_agent_a.chat_autonomy_mode(),
        ChatAutonomyMode::ApprovalRequired
    );

    backend
        .create_agent(
            &Agent::new(
                agent_b.clone(),
                org_b.clone(),
                team_b.clone(),
                "Planner B",
                "planner",
                RuntimeKind::CursorCloud,
            )
            .unwrap()
            .with_chat_autonomy_mode(ChatAutonomyMode::PlanReadOnly),
            None,
            None,
        )
        .await
        .expect("create agent_b");
    let created_agent_b = backend
        .get_agent(&org_b, &agent_b)
        .await
        .unwrap()
        .expect("agent_b persisted");
    assert_eq!(
        created_agent_b.chat_autonomy_mode(),
        ChatAutonomyMode::PlanReadOnly
    );

    // Invalid `agents.chat_autonomy_mode` fails Postgres CHECK constraint (23514).
    let bad_mode_err = sqlx::query(
        r#"UPDATE agents SET chat_autonomy_mode = 'root_shell' WHERE org_id = $1 AND id = $2"#,
    )
    .bind(org_a.as_str())
    .bind(agent_a.as_str())
    .execute(&db.pool)
    .await
    .expect_err("invalid chat_autonomy_mode must fail CHECK constraint");
    assert_eq!(
        bad_mode_err
            .as_database_error()
            .and_then(|e| e.code())
            .as_deref(),
        Some("23514")
    );

    // Mutate agent_a chat_autonomy_mode via `mutate_agent_config`.
    assert!(
        backend
            .mutate_agent_config(
                &org_a,
                &agent_a,
                &AgentConfigMutation {
                    chat_autonomy_mode: Some(ChatAutonomyMode::AutoEdit),
                    ..Default::default()
                },
            )
            .await
            .expect("update agent chat_autonomy_mode")
    );
    let updated_agent = backend
        .get_agent(&org_a, &agent_a)
        .await
        .unwrap()
        .expect("agent exists");
    assert_eq!(
        updated_agent.chat_autonomy_mode(),
        ChatAutonomyMode::AutoEdit
    );
    // Verify 0014 widened CHECK constraints persist `auto_approve` (Codex) and `full_access` on
    // both `agents` and `agent_chat_sessions`, while rejecting `auto_approve` on non-Codex runtimes.
    assert!(
        backend
            .mutate_agent_config(
                &org_a,
                &agent_a,
                &AgentConfigMutation {
                    chat_autonomy_mode: Some(ChatAutonomyMode::AutoApprove),
                    ..Default::default()
                },
            )
            .await
            .expect("Codex agent persists auto_approve")
    );
    assert_eq!(
        backend
            .get_agent(&org_a, &agent_a)
            .await
            .unwrap()
            .expect("agent exists")
            .chat_autonomy_mode(),
        ChatAutonomyMode::AutoApprove
    );
    let sess_auto_approve = ChatSessionId::new("chat_lcr_auto_approve").unwrap();
    let created_auto_approve = backend
        .create_chat_session(&NewChatSessionInput {
            id: sess_auto_approve.clone(),
            org_id: org_a.clone(),
            agent_id: agent_a.clone(),
            scope_kind: ChatScopeKind::Workspace,
            product_id: None,
            project_id: None,
            ticket_id: None,
            title: "AutoApprove Session".into(),
            pinned: false,
            repository: None,
            base_ref: None,
            autonomy_override: Some(ChatAutonomyMode::AutoApprove),
        })
        .await
        .expect("Codex session persists auto_approve");
    assert_eq!(
        created_auto_approve.autonomy_override,
        Some(ChatAutonomyMode::AutoApprove)
    );
    assert!(
        backend
            .mutate_agent_config(
                &org_a,
                &agent_a,
                &AgentConfigMutation {
                    chat_autonomy_mode: Some(ChatAutonomyMode::FullAccess),
                    ..Default::default()
                },
            )
            .await
            .expect("agent persists full_access")
    );
    let updated_full_access = backend
        .mutate_chat_session(
            &org_a,
            &sess_auto_approve,
            &ChatSessionMutation {
                autonomy_override: Some(Some(ChatAutonomyMode::FullAccess)),
                ..Default::default()
            },
        )
        .await
        .expect("session persists full_access")
        .expect("session exists");
    assert_eq!(
        updated_full_access.autonomy_override,
        Some(ChatAutonomyMode::FullAccess)
    );
    let non_codex_auto_approve_err = backend
        .mutate_agent_config(
            &org_a,
            &agent_a,
            &AgentConfigMutation {
                runtime_kind: Some(RuntimeKind::Antigravity),
                chat_autonomy_mode: Some(ChatAutonomyMode::AutoApprove),
                ..Default::default()
            },
        )
        .await
        .expect_err("non-Codex runtime must reject auto_approve");
    assert!(matches!(
        non_codex_auto_approve_err,
        OwnerError::BadRequest(_)
    ));
    // Verify switching a FullAccess Codex agent with an `auto_approve` session override to
    // Antigravity monotonically steps that session down to `auto_edit` inside the transaction.
    backend
        .mutate_chat_session(
            &org_a,
            &sess_auto_approve,
            &ChatSessionMutation {
                autonomy_override: Some(Some(ChatAutonomyMode::AutoApprove)),
                ..Default::default()
            },
        )
        .await
        .expect("re-pin session to auto_approve");
    backend
        .mutate_agent_config(
            &org_a,
            &agent_a,
            &AgentConfigMutation {
                runtime_kind: Some(RuntimeKind::Antigravity),
                ..Default::default()
            },
        )
        .await
        .expect("switch FullAccess Codex agent to Antigravity");
    let stepped_down = backend
        .get_chat_session(&org_a, &sess_auto_approve)
        .await
        .unwrap()
        .expect("session exists");
    assert_eq!(
        stepped_down.autonomy_override,
        Some(ChatAutonomyMode::AutoEdit)
    );

    // Seed product with explicit `allowed_repositories = ["acme/core"]`.
    let allowed_repo = RepoIdentifier::parse("acme/core").unwrap();
    let policy_a = ProductPolicy::new(
        org_a.clone(),
        prod_a.clone(),
        PolicyScope::new(
            vec![allowed_repo.clone()],
            vec![],
            vec![ActionType::ReadRepo, ActionType::OpenPullRequest],
        )
        .unwrap(),
    );
    backend
        .create_product_with_policy(&sample_product(&org_a, &prod_a), &policy_a, &[])
        .await
        .expect("create prod_a");

    // Concurrency regression on a product-scoped session: exercise concurrent
    // `mutate_agent_config` (Codex -> Antigravity runtime flip updating `agent_chat_sessions`),
    // `mutate_chat_session`, `enqueue_chat_turn`, and `claim_next_queued_chat_turn` to verify
    // canonical lock ordering (`products -> agents -> agent_chat_sessions`) produces zero AB-BA
    // deadlocks.
    backend
        .mutate_agent_config(
            &org_a,
            &agent_a,
            &AgentConfigMutation {
                runtime_kind: Some(RuntimeKind::Codex),
                chat_autonomy_mode: Some(ChatAutonomyMode::FullAccess),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let sess_lock_order = ChatSessionId::new("chat_lcr_prod_lock_order").unwrap();
    backend
        .create_chat_session(&NewChatSessionInput {
            id: sess_lock_order.clone(),
            org_id: org_a.clone(),
            agent_id: agent_a.clone(),
            scope_kind: ChatScopeKind::Product,
            product_id: Some(prod_a.clone()),
            project_id: None,
            ticket_id: None,
            title: "Product Lock Order Session".into(),
            pinned: false,
            repository: Some(allowed_repo.as_str().to_string()),
            base_ref: Some("main".into()),
            autonomy_override: Some(ChatAutonomyMode::AutoApprove),
        })
        .await
        .expect("create product-scoped lock-order session");
    let flip_mutation = AgentConfigMutation {
        runtime_kind: Some(RuntimeKind::Antigravity),
        ..Default::default()
    };
    let sess_mutation = ChatSessionMutation {
        title: Some("Concurrent Session Update".to_string()),
        autonomy_override: Some(Some(ChatAutonomyMode::AutoEdit)),
        ..Default::default()
    };
    let turn_id_lock_order = ChatTurnId::new("cturn_pg_lock_order").unwrap();
    let turn_input = EnqueueChatTurnInput {
        org_id: org_a.clone(),
        session_id: sess_lock_order.clone(),
        turn_id: turn_id_lock_order.clone(),
        owner_message_id: ChatMessageId::new("cmsg_pg_lock_order").unwrap(),
        mode: ChatTurnMode::Send,
        initial_status: ChatTurnStatus::Queued,
        content: "Concurrent turn submission".to_string(),
    };
    let (res_agent_flip, res_sess_mut, res_turn_enq, res_turn_claim) = tokio::join!(
        backend.mutate_agent_config(&org_a, &agent_a, &flip_mutation),
        backend.mutate_chat_session(&org_a, &sess_lock_order, &sess_mutation),
        backend.enqueue_chat_turn(&turn_input),
        backend.claim_next_queued_chat_turn(&org_a, &sess_lock_order),
    );
    res_agent_flip.expect("concurrent runtime flip must succeed without deadlock");
    res_sess_mut.expect("concurrent session mutation must succeed without deadlock");
    res_turn_enq.expect("concurrent turn submission must succeed without deadlock");
    let initial_claim =
        res_turn_claim.expect("concurrent turn claim must succeed without deadlock");
    let post_concurrent_sess = backend
        .get_chat_session(&org_a, &sess_lock_order)
        .await
        .unwrap()
        .expect("session exists");
    assert_eq!(post_concurrent_sess.title, "Concurrent Session Update");
    assert_eq!(
        post_concurrent_sess.autonomy_override,
        Some(ChatAutonomyMode::AutoEdit)
    );
    let claimed_turn_id = match initial_claim.claimed {
        Some(claimed) => claimed.id,
        None => {
            backend
                .claim_next_queued_chat_turn(&org_a, &sess_lock_order)
                .await
                .expect("follow-up claim must succeed")
                .claimed
                .expect("enqueued turn must be claimable")
                .id
        }
    };
    assert_eq!(claimed_turn_id, turn_id_lock_order);

    // Reset to Codex + ApprovalRequired so we can verify monotonic attenuation below.
    backend
        .mutate_agent_config(
            &org_a,
            &agent_a,
            &AgentConfigMutation {
                runtime_kind: Some(RuntimeKind::Codex),
                chat_autonomy_mode: Some(ChatAutonomyMode::ApprovalRequired),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // 2. Monotonic autonomy attenuation & allowed_repositories guard on session create/mutate.
    let escalation_err = backend
        .create_chat_session(&NewChatSessionInput {
            id: ChatSessionId::new("chat_lcr_escalate").unwrap(),
            org_id: org_a.clone(),
            agent_id: agent_a.clone(),
            scope_kind: ChatScopeKind::Product,
            product_id: Some(prod_a.clone()),
            project_id: None,
            ticket_id: None,
            title: "Escalated".into(),
            pinned: false,
            repository: Some(allowed_repo.as_str().to_string()),
            base_ref: Some("main".into()),
            autonomy_override: Some(ChatAutonomyMode::AutoEdit),
        })
        .await
        .expect_err("escalating autonomy_override above agent ceiling must fail");
    assert!(matches!(escalation_err, OwnerError::Forbidden(_)));

    let disallowed_repo_err = backend
        .create_chat_session(&NewChatSessionInput {
            id: ChatSessionId::new("chat_lcr_bad_repo").unwrap(),
            org_id: org_a.clone(),
            agent_id: agent_a.clone(),
            scope_kind: ChatScopeKind::Product,
            product_id: Some(prod_a.clone()),
            project_id: None,
            ticket_id: None,
            title: "Disallowed Repo".into(),
            pinned: false,
            repository: Some("acme/secret-repo".into()),
            base_ref: None,
            autonomy_override: None,
        })
        .await
        .expect_err("disallowed product repository must fail");
    assert!(matches!(disallowed_repo_err, OwnerError::Forbidden(_)));

    // Step-down override (`plan_read_only` <= `approval_required`) and allowed repo succeed.
    let sess_a = ChatSessionId::new("chat_lcr_a1").unwrap();
    let created_sess = backend
        .create_chat_session(&NewChatSessionInput {
            id: sess_a.clone(),
            org_id: org_a.clone(),
            agent_id: agent_a.clone(),
            scope_kind: ChatScopeKind::Product,
            product_id: Some(prod_a.clone()),
            project_id: None,
            ticket_id: None,
            title: "Repo Bound Session".into(),
            pinned: false,
            repository: Some(allowed_repo.as_str().to_string()),
            base_ref: Some("main".into()),
            autonomy_override: Some(ChatAutonomyMode::PlanReadOnly),
        })
        .await
        .expect("create valid repo-bound session");
    assert_eq!(created_sess.repository.as_deref(), Some("acme/core"));
    assert_eq!(created_sess.base_ref.as_deref(), Some("main"));
    assert_eq!(
        created_sess.autonomy_override,
        Some(ChatAutonomyMode::PlanReadOnly)
    );
    assert_eq!(created_sess.last_read_seq, 0);
    assert!(!created_sess.needs_attention);

    let sess_b = ChatSessionId::new("chat_lcr_b1").unwrap();
    backend
        .create_chat_session(&NewChatSessionInput {
            id: sess_b.clone(),
            org_id: org_b.clone(),
            agent_id: agent_b.clone(),
            scope_kind: ChatScopeKind::Workspace,
            product_id: None,
            project_id: None,
            ticket_id: None,
            title: "Org B Session".into(),
            pinned: false,
            repository: None,
            base_ref: None,
            autonomy_override: None,
        })
        .await
        .expect("create org_b session");

    // 3. Durable turns (`enqueue`, `claim`, `complete`, `cancel_queued`) & composite FK guards.
    let turn1_id = ChatTurnId::new("turn_lcr_1").unwrap();
    let msg1_id = ChatMessageId::new("cmsg_lcr_owner_1").unwrap();
    let (_s_after_q1, owner_msg_1, turn_1) = backend
        .enqueue_chat_turn(&EnqueueChatTurnInput {
            turn_id: turn1_id.clone(),
            owner_message_id: msg1_id.clone(),
            org_id: org_a.clone(),
            session_id: sess_a.clone(),
            mode: ChatTurnMode::Send,
            initial_status: ChatTurnStatus::Queued,
            content: "Inspect Cargo.toml".into(),
        })
        .await
        .expect("enqueue turn 1");
    assert_eq!(turn_1.turn_seq, 1);
    assert_eq!(turn_1.status, ChatTurnStatus::Queued);
    assert_eq!(turn_1.owner_message_id.as_ref(), Some(&owner_msg_1.id));

    let turn2_id = ChatTurnId::new("turn_lcr_2").unwrap();
    let (_s_after_q2, _owner_msg_2, turn_2) = backend
        .enqueue_chat_turn(&EnqueueChatTurnInput {
            turn_id: turn2_id.clone(),
            owner_message_id: ChatMessageId::new("cmsg_lcr_owner_2").unwrap(),
            org_id: org_a.clone(),
            session_id: sess_a.clone(),
            mode: ChatTurnMode::Send,
            initial_status: ChatTurnStatus::Queued,
            content: "Cancel me while queued".into(),
        })
        .await
        .expect("enqueue turn 2");
    assert_eq!(turn_2.turn_seq, 2);
    assert_eq!(turn_2.status, ChatTurnStatus::Queued);

    // Claim next queued turn -> claims turn 1 (`turn_seq = 1`) and transitions to `running`.
    let claimed = backend
        .claim_next_queued_chat_turn(&org_a, &sess_a)
        .await
        .expect("claim turn 1")
        .claimed
        .expect("turn 1 claimed");
    assert_eq!(claimed.id, turn1_id);
    assert_eq!(claimed.status, ChatTurnStatus::Running);
    assert!(claimed.started_at.is_some());

    // While turn 1 is running, `claim_next_queued_chat_turn` returns `None` (serial per session).
    assert!(
        backend
            .claim_next_queued_chat_turn(&org_a, &sess_a)
            .await
            .expect("serial claim check")
            .claimed
            .is_none()
    );

    // Cancel queued turn 2 while turn 1 is running.
    let (cancelled_2, cancelled_event) = backend
        .cancel_queued_chat_turn(&org_a, &sess_a, &turn2_id, "cancelled before start")
        .await
        .expect("cancel queued turn 2")
        .expect("turn 2 cancelled");
    assert_eq!(cancelled_2.status, ChatTurnStatus::Interrupted);
    assert_eq!(
        cancelled_2.error_summary.as_deref(),
        Some("cancelled before start")
    );

    let ev1 = backend
        .append_chat_event(&AppendChatEventInput {
            org_id: org_a.clone(),
            session_id: sess_a.clone(),
            turn_id: Some(turn1_id.clone()),
            event_type: "turn_started".into(),
            payload_json: json!({ "runtime_kind": "codex" }),
            mark_needs_attention: false,
        })
        .await
        .expect("append event 1");
    assert_eq!(cancelled_event.seq, 1);
    assert_eq!(cancelled_event.event_type, "turn_interrupted");
    assert_eq!(ev1.seq, 2);

    // Complete turn 1 with agent reply, checkpoint ref and terminal event.
    let (sess_done, completed_1, agent_msg_1, ev2) = backend
        .complete_chat_turn(&CompleteChatTurnInput {
            org_id: org_a.clone(),
            session_id: sess_a.clone(),
            turn_id: turn1_id.clone(),
            status: ChatTurnStatus::Completed,
            agent_message: Some(AppendChatMessageInput {
                id: ChatMessageId::new("cmsg_lcr_agent_1").unwrap(),
                org_id: org_a.clone(),
                session_id: sess_a.clone(),
                role: ChatMessageRole::Agent,
                content: "Cargo.toml looks healthy.".into(),
                model: Some("codex-test".into()),
                status: ChatMessageStatus::Completed,
            }),
            checkpoint_ref: Some("refs/dispatch/checkpoints/chat_lcr_a1/1".into()),
            error_summary: None,
            mark_needs_attention: false,
        })
        .await
        .expect("complete turn 1");
    assert_eq!(completed_1.status, ChatTurnStatus::Completed);
    assert_eq!(
        completed_1.checkpoint_ref.as_deref(),
        Some("refs/dispatch/checkpoints/chat_lcr_a1/1")
    );
    assert!(agent_msg_1.is_some());
    assert_eq!(sess_done.message_count, 3);

    // Duplicate (session_id, turn_seq) fails Postgres UNIQUE constraint (23505).
    let dup_turn_err = sqlx::query(
        r#"
        INSERT INTO agent_chat_turns (id, org_id, session_id, turn_seq, mode, status)
        VALUES ('turn_dup_seq', $1, $2, 1, 'send', 'queued')
        "#,
    )
    .bind(org_a.as_str())
    .bind(sess_a.as_str())
    .execute(&db.pool)
    .await
    .expect_err("duplicate (session_id, turn_seq) must fail with 23505");
    assert_eq!(
        dup_turn_err
            .as_database_error()
            .and_then(|e| e.code())
            .as_deref(),
        Some("23505")
    );

    // Cross-org FK on `agent_chat_turns` fails with 23503.
    let cross_org_turn_err = sqlx::query(
        r#"
        INSERT INTO agent_chat_turns (id, org_id, session_id, turn_seq, mode, status)
        VALUES ('turn_cross_org', $1, $2, 99, 'send', 'queued')
        "#,
    )
    .bind(org_b.as_str())
    .bind(sess_a.as_str())
    .execute(&db.pool)
    .await
    .expect_err("cross-org session_id on agent_chat_turns must fail FK 23503");
    assert_eq!(
        cross_org_turn_err
            .as_database_error()
            .and_then(|e| e.code())
            .as_deref(),
        Some("23503")
    );

    // 4. `agent_chat_events`: ordered append, `since_seq`, JSON object CHECK, cross-session turn FK.
    assert_eq!(ev2.seq, 3);

    let tail = backend
        .list_chat_events_since(&org_a, &sess_a, 2)
        .await
        .expect("list events since seq 2");
    assert_eq!(tail.len(), 1);
    assert_eq!(tail[0].seq, 3);
    assert_eq!(tail[0].event_type, "turn_completed");

    // Cross-org read returns empty.
    assert!(
        backend
            .list_chat_events_since(&org_b, &sess_a, 0)
            .await
            .unwrap()
            .is_empty()
    );

    // Non-object `payload_json` fails Postgres CHECK (23514).
    let non_obj_event_err = sqlx::query(
        r#"
        INSERT INTO agent_chat_events (org_id, session_id, seq, event_type, payload_json)
        VALUES ($1, $2, 99, 'bad_payload', '["not-an-object"]'::jsonb)
        "#,
    )
    .bind(org_a.as_str())
    .bind(sess_a.as_str())
    .execute(&db.pool)
    .await
    .expect_err("non-object payload_json must fail CHECK 23514");
    assert_eq!(
        non_obj_event_err
            .as_database_error()
            .and_then(|e| e.code())
            .as_deref(),
        Some("23514")
    );

    // Cross-session `turn_id` on `agent_chat_events` fails composite FK (23503).
    let cross_sess_ev_err = sqlx::query(
        r#"
        INSERT INTO agent_chat_events (org_id, session_id, seq, turn_id, event_type, payload_json)
        VALUES ($1, $2, 1, $3, 'turn_started', '{}'::jsonb)
        "#,
    )
    .bind(org_b.as_str())
    .bind(sess_b.as_str())
    .bind(turn1_id.as_str())
    .execute(&db.pool)
    .await
    .expect_err("cross-session turn_id on agent_chat_events must fail FK 23503");
    assert_eq!(
        cross_sess_ev_err
            .as_database_error()
            .and_then(|e| e.code())
            .as_deref(),
        Some("23503")
    );

    // 5. `agent_chat_runtime_handles`: upsert, get, delete, org isolation, JSON object CHECK.
    let now = Utc::now();
    backend
        .upsert_chat_runtime_handle(&AgentChatRuntimeHandleRecord {
            org_id: org_a.clone(),
            session_id: sess_a.clone(),
            runtime_kind: RuntimeKind::Codex,
            handle_json: json!({ "thread_id": "thr_1" }),
            updated_at: now,
        })
        .await
        .expect("upsert handle");
    let loaded_handle = backend
        .get_chat_runtime_handle(&org_a, &sess_a)
        .await
        .expect("get handle")
        .expect("handle exists");
    assert_eq!(loaded_handle.handle_json["thread_id"], "thr_1");
    assert!(
        backend
            .get_chat_runtime_handle(&org_b, &sess_a)
            .await
            .unwrap()
            .is_none(),
        "org_b must not read org_a runtime handle"
    );

    // Upsert replaces handle_json cleanly.
    backend
        .upsert_chat_runtime_handle(&AgentChatRuntimeHandleRecord {
            org_id: org_a.clone(),
            session_id: sess_a.clone(),
            runtime_kind: RuntimeKind::Codex,
            handle_json: json!({ "thread_id": "thr_2" }),
            updated_at: Utc::now(),
        })
        .await
        .expect("upsert handle v2");
    assert_eq!(
        backend
            .get_chat_runtime_handle(&org_a, &sess_a)
            .await
            .unwrap()
            .unwrap()
            .handle_json["thread_id"],
        "thr_2"
    );
    assert!(
        backend
            .delete_chat_runtime_handle(&org_a, &sess_a)
            .await
            .unwrap()
    );
    assert!(
        backend
            .get_chat_runtime_handle(&org_a, &sess_a)
            .await
            .unwrap()
            .is_none()
    );

    // 6. `needs_attention`, `snoozed_until`, `worktree_path`, and `mark_chat_session_read`.
    let snooze_ts = Utc::now() + ChronoDuration::hours(2);
    let updated_meta = backend
        .mutate_chat_session(
            &org_a,
            &sess_a,
            &ChatSessionMutation {
                snoozed_until: Some(Some(snooze_ts)),
                needs_attention: Some(true),
                ..Default::default()
            },
        )
        .await
        .expect("set snoozed_until & needs_attention")
        .expect("session exists");
    assert!(updated_meta.needs_attention);
    assert!(updated_meta.snoozed_until.is_some());

    // Monotonic read cursor clears `needs_attention` once caught up to latest event seq (3).
    let after_read = backend
        .mark_chat_session_read(&org_a, &sess_a, Some(3))
        .await
        .expect("mark read")
        .expect("session exists");
    assert_eq!(after_read.last_read_seq, 3);
    assert!(!after_read.needs_attention);

    // Lower read_seq does not regress `last_read_seq`.
    let after_lower_read = backend
        .mark_chat_session_read(&org_a, &sess_a, Some(1))
        .await
        .expect("mark read lower")
        .expect("session exists");
    assert_eq!(after_lower_read.last_read_seq, 3);

    // Negative `last_read_seq` fails CHECK constraint (23514).
    let neg_read_err = sqlx::query(
        r#"UPDATE agent_chat_sessions SET last_read_seq = -1 WHERE org_id = $1 AND id = $2"#,
    )
    .bind(org_a.as_str())
    .bind(sess_a.as_str())
    .execute(&db.pool)
    .await
    .expect_err("negative last_read_seq must fail CHECK 23514");
    assert_eq!(
        neg_read_err
            .as_database_error()
            .and_then(|e| e.code())
            .as_deref(),
        Some("23514")
    );

    // 7. Archived product (`products FOR SHARE`) blocks `enqueue_chat_turn` and non-archive updates,
    //    while still permitting defensive archive-only update.
    backend
        .mutate_product(
            &org_a,
            &prod_a,
            &ProductMutation {
                status: Some(ProductStatus::Archived),
                ..Default::default()
            },
        )
        .await
        .expect("archive prod_a");

    assert!(matches!(
        backend
            .enqueue_chat_turn(&EnqueueChatTurnInput {
                turn_id: ChatTurnId::new("turn_lcr_archived").unwrap(),
                owner_message_id: ChatMessageId::new("cmsg_lcr_archived").unwrap(),
                org_id: org_a.clone(),
                session_id: sess_a.clone(),
                mode: ChatTurnMode::Send,
                initial_status: ChatTurnStatus::Queued,
                content: "Blocked on archived product".into(),
            })
            .await,
        Err(OwnerError::Conflict(_))
    ));

    assert!(matches!(
        backend
            .mutate_chat_session(
                &org_a,
                &sess_a,
                &ChatSessionMutation {
                    needs_attention: Some(false),
                    ..Default::default()
                },
            )
            .await,
        Err(OwnerError::Conflict(_))
    ));

    let def_archived = backend
        .mutate_chat_session(
            &org_a,
            &sess_a,
            &ChatSessionMutation {
                status: Some(ChatSessionStatus::Archived),
                ..Default::default()
            },
        )
        .await
        .expect("defensive archive-only update must succeed")
        .expect("session exists");
    assert_eq!(def_archived.status, ChatSessionStatus::Archived);

    // 8. Migration 0012 CHECK constraints (`repo_requires_product`, `base_ref_requires_repo`),
    //    `idx_agent_chat_turns_single_running`, `claim_next_queued_chat_turn` archived guard,
    //    and concurrent `tokio::join!` enqueue/append serialization.
    let ws_repo_err = backend
        .create_chat_session(&NewChatSessionInput {
            id: ChatSessionId::new("chat_lcr_ws_repo").unwrap(),
            org_id: org_b.clone(),
            agent_id: agent_b.clone(),
            scope_kind: ChatScopeKind::Workspace,
            product_id: None,
            project_id: None,
            ticket_id: None,
            title: "Disallowed Workspace Repo".into(),
            pinned: false,
            repository: Some("acme/core".into()),
            base_ref: None,
            autonomy_override: None,
        })
        .await
        .expect_err("workspace-scoped repo binding must fail with BadRequest");
    assert!(matches!(ws_repo_err, OwnerError::BadRequest(_)));

    // Concurrent enqueue_chat_turn calls serialize cleanly with contiguous `turn_seq` 1..=3
    // and only a single concurrent `claim_next_queued_chat_turn` wins (`idx_agent_chat_turns_single_running`).
    let q_in_1 = EnqueueChatTurnInput {
        turn_id: ChatTurnId::new("turn_conc_1").unwrap(),
        owner_message_id: ChatMessageId::new("cmsg_conc_t1").unwrap(),
        org_id: org_b.clone(),
        session_id: sess_b.clone(),
        mode: ChatTurnMode::Send,
        initial_status: ChatTurnStatus::Queued,
        content: "Concurrent turn 1".into(),
    };
    let q_in_2 = EnqueueChatTurnInput {
        turn_id: ChatTurnId::new("turn_conc_2").unwrap(),
        owner_message_id: ChatMessageId::new("cmsg_conc_t2").unwrap(),
        org_id: org_b.clone(),
        session_id: sess_b.clone(),
        mode: ChatTurnMode::Send,
        initial_status: ChatTurnStatus::Queued,
        content: "Concurrent turn 2".into(),
    };
    let q_in_3 = EnqueueChatTurnInput {
        turn_id: ChatTurnId::new("turn_conc_3").unwrap(),
        owner_message_id: ChatMessageId::new("cmsg_conc_t3").unwrap(),
        org_id: org_b.clone(),
        session_id: sess_b.clone(),
        mode: ChatTurnMode::Send,
        initial_status: ChatTurnStatus::Queued,
        content: "Concurrent turn 3".into(),
    };
    let (e1, e2, e3) = tokio::join!(
        backend.enqueue_chat_turn(&q_in_1),
        backend.enqueue_chat_turn(&q_in_2),
        backend.enqueue_chat_turn(&q_in_3),
    );
    e1.expect("concurrent enqueue 1");
    e2.expect("concurrent enqueue 2");
    e3.expect("concurrent enqueue 3");

    let (c1, c2) = tokio::join!(
        backend.claim_next_queued_chat_turn(&org_b, &sess_b),
        backend.claim_next_queued_chat_turn(&org_b, &sess_b),
    );
    let claimed_count = [c1.unwrap().claimed, c2.unwrap().claimed]
        .into_iter()
        .flatten()
        .count();
    assert_eq!(
        claimed_count, 1,
        "only one concurrent claim_next_queued_chat_turn may transition a turn to running"
    );

    // Archiving `sess_b` causes `claim_next_queued_chat_turn` to refuse claiming and interrupt queued turns.
    backend
        .mutate_chat_session(
            &org_b,
            &sess_b,
            &ChatSessionMutation {
                status: Some(ChatSessionStatus::Archived),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let arch_claim = backend
        .claim_next_queued_chat_turn(&org_b, &sess_b)
        .await
        .unwrap();
    assert!(arch_claim.claimed.is_none());
    assert_eq!(
        arch_claim.interrupted.len(),
        2,
        "remaining queued turns must be returned as interrupted when session is archived"
    );
    assert!(arch_claim.interrupted.iter().all(
        |(turn, event)| turn.error_summary.is_some() && event.event_type == "turn_interrupted"
    ));

    db.cleanup().await;
}

#[tokio::test]
async fn migration_0012_upgrades_populated_0011_database_cleanly() {
    let Some(url) = test_database_url() else {
        return;
    };
    let schema = format!("dispatch_upg12_{:016x}", rand::random::<u64>());
    let admin_pool = PgPoolOptions::new()
        .max_connections(2)
        .acquire_timeout(Duration::from_secs(10))
        .connect(&url)
        .await
        .expect("connect admin");
    sqlx::query(&format!(r#"CREATE SCHEMA "{schema}""#))
        .execute(&admin_pool)
        .await
        .expect("create schema");

    let schema_hook = schema.clone();
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .acquire_timeout(Duration::from_secs(10))
        .after_connect(move |conn, _meta| {
            let stmt = format!(r#"SET search_path TO "{schema_hook}""#);
            Box::pin(async move {
                sqlx::query(&stmt).execute(conn).await?;
                Ok(())
            })
        })
        .connect(&url)
        .await
        .expect("connect pool");

    // Apply migrations 0001..=0011 manually, seed existing agents & sessions, then apply 0012!
    let migrations_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations");
    let mut entries: Vec<std::path::PathBuf> = std::fs::read_dir(&migrations_dir)
        .expect("read migrations dir")
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("sql"))
        .collect();
    entries.sort();

    for path in entries
        .iter()
        .filter(|p| p.file_name().unwrap().to_str().unwrap() < "0012_")
    {
        let sql = std::fs::read_to_string(path).expect("read sql");
        sqlx::raw_sql(&sql)
            .execute(&pool)
            .await
            .unwrap_or_else(|e| panic!("migration {} failed: {e}", path.display()));
    }

    sqlx::query(
        "INSERT INTO organizations (id, name, slug) VALUES ('org_upg', 'Upgrade Org', 'upg')",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO teams (id, org_id, name, team_key) VALUES ('team_upg', 'org_upg', 'Core', 'COR')")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO agents (id, org_id, team_id, name, role, runtime_kind) VALUES ('agt_upg', 'org_upg', 'team_upg', 'Legacy Bot', 'engineer', 'codex')",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO agent_chat_sessions (id, org_id, agent_id, scope_kind, title) VALUES ('chat_upg', 'org_upg', 'agt_upg', 'workspace', 'Legacy Chat')",
    )
    .execute(&pool)
    .await
    .unwrap();

    // Now apply migration 0012 on top of the populated 0011 database!
    let sql_0012 =
        std::fs::read_to_string(migrations_dir.join("0012_live_chat_runtime_engine.sql"))
            .expect("read 0012");
    sqlx::raw_sql(&sql_0012)
        .execute(&pool)
        .await
        .expect("0012 upgrade on populated 0011 DB must succeed");

    let mode: String = sqlx::query_scalar(
        "SELECT chat_autonomy_mode FROM agents WHERE org_id = 'org_upg' AND id = 'agt_upg'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(mode, "approval_required");

    let (read_seq, attn): (i64, bool) = sqlx::query_as(
        "SELECT last_read_seq, needs_attention FROM agent_chat_sessions WHERE org_id = 'org_upg' AND id = 'chat_upg'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(read_seq, 0);
    assert!(!attn);

    // Cleanup schema.
    pool.close().await;
    let _ = sqlx::query(&format!(r#"DROP SCHEMA IF EXISTS "{schema}" CASCADE"#))
        .execute(&admin_pool)
        .await;
    admin_pool.close().await;
}

#[tokio::test]
async fn postgres_runtime_provider_configs_persist_encrypted_secrets_and_enforce_constraints() {
    let Some(db) = TestDb::setup().await else {
        return;
    };

    use dispatch_server::owner::{OwnerBackend as _, PostgresOwnerBackend};

    let backend = PostgresOwnerBackend::new(db.repos());
    let org_id = OrgId::new("org_pg_prov").unwrap();
    let now = Utc::now();
    sqlx::query(
        "INSERT INTO organizations (id, name, slug) VALUES ($1, 'Provider Org', 'prov-org')",
    )
    .bind(org_id.as_str())
    .execute(db.repos().pool())
    .await
    .expect("seed org");

    let cipher = dispatch_server::auth::SecretCipher::generate_ephemeral().expect("cipher");
    let aad = b"dispatch:provider-secret:v1:org_pg_prov:cursor_cloud";
    let (ct, nonce) = cipher
        .encrypt(aad, b"cursor_pg_encrypted_secret_value")
        .expect("encrypt");

    let record = dispatch_server::owner::backend::RuntimeProviderConfigRecord {
        org_id: org_id.clone(),
        runtime_kind: RuntimeKind::CursorCloud,
        mode: "cloud_api".to_string(),
        config_json: json!({ "api_base_url": "https://api.cursor.com" }),
        encrypted_secret_blob: Some(ct.clone()),
        secret_nonce: Some(nonce.clone()),
        enabled: true,
        last_verified_at: Some(now),
        last_status: Some("connected".to_string()),
        last_error: None,
        created_at: now,
        updated_at: now,
    };

    let saved = backend
        .upsert_runtime_provider_config(&record)
        .await
        .expect("upsert provider config");
    assert_eq!(saved.mode, "cloud_api");
    assert_eq!(saved.encrypted_secret_blob.as_deref(), Some(ct.as_slice()));
    assert_eq!(saved.secret_nonce.as_deref(), Some(nonce.as_slice()));

    let fetched = backend
        .get_runtime_provider_config(&org_id, RuntimeKind::CursorCloud)
        .await
        .expect("get provider config")
        .expect("record exists");
    let decrypted = cipher
        .decrypt_token(
            aad,
            fetched.encrypted_secret_blob.as_deref().unwrap(),
            fetched.secret_nonce.as_deref().unwrap(),
        )
        .expect("decrypt persisted secret");
    assert_eq!(decrypted.expose(), "cursor_pg_encrypted_secret_value");

    let listed = backend
        .list_runtime_provider_configs(&org_id)
        .await
        .expect("list org configs");
    assert_eq!(listed.len(), 1);

    let all = backend
        .list_all_runtime_provider_configs()
        .await
        .expect("list all configs");
    assert!(
        all.iter()
            .any(|r| r.org_id == org_id && r.runtime_kind == RuntimeKind::CursorCloud)
    );

    // ON CONFLICT ... DO UPDATE: secret rotation & config update preserves `created_at`.
    let (ct2, nonce2) = cipher
        .encrypt(aad, b"cursor_pg_rotated_secret_v2")
        .expect("encrypt rotated");
    let rotated = dispatch_server::owner::backend::RuntimeProviderConfigRecord {
        encrypted_secret_blob: Some(ct2.clone()),
        secret_nonce: Some(nonce2.clone()),
        updated_at: now + chrono::Duration::seconds(5),
        ..record.clone()
    };
    let saved_rotated = backend
        .upsert_runtime_provider_config(&rotated)
        .await
        .expect("rotate encrypted secret");
    assert_eq!(saved_rotated.created_at, saved.created_at);
    assert_eq!(
        cipher
            .decrypt_token(
                aad,
                saved_rotated.encrypted_secret_blob.as_deref().unwrap(),
                saved_rotated.secret_nonce.as_deref().unwrap(),
            )
            .expect("decrypt rotated")
            .expose(),
        "cursor_pg_rotated_secret_v2"
    );

    // ON CONFLICT ... DO UPDATE: mode switch (`cloud_api` -> `local_acp`) and clearing secret to NULL.
    let cleared = dispatch_server::owner::backend::RuntimeProviderConfigRecord {
        mode: "local_acp".to_string(),
        config_json: json!({}),
        encrypted_secret_blob: None,
        secret_nonce: None,
        last_status: Some("auth_required".to_string()),
        updated_at: now + chrono::Duration::seconds(10),
        ..record.clone()
    };
    let saved_cleared = backend
        .upsert_runtime_provider_config(&cleared)
        .await
        .expect("switch mode and clear secret");
    assert_eq!(saved_cleared.mode, "local_acp");
    assert!(saved_cleared.encrypted_secret_blob.is_none());
    assert!(saved_cleared.secret_nonce.is_none());
    assert_eq!(saved_cleared.created_at, saved.created_at);

    // Reject unpaired secrets (`(Some(blob), None)` & `(None, Some(nonce))`) and invalid nonce length
    // both via backend and directly against Postgres CHECK constraints.
    let bad_nonce = dispatch_server::owner::backend::RuntimeProviderConfigRecord {
        secret_nonce: Some(vec![1, 2, 3]),
        ..record.clone()
    };
    assert!(
        backend
            .upsert_runtime_provider_config(&bad_nonce)
            .await
            .is_err()
    );
    let blob_without_nonce = dispatch_server::owner::backend::RuntimeProviderConfigRecord {
        encrypted_secret_blob: Some(ct.clone()),
        secret_nonce: None,
        ..record.clone()
    };
    assert!(
        backend
            .upsert_runtime_provider_config(&blob_without_nonce)
            .await
            .is_err()
    );
    let nonce_without_blob = dispatch_server::owner::backend::RuntimeProviderConfigRecord {
        encrypted_secret_blob: None,
        secret_nonce: Some(nonce.clone()),
        ..record
    };
    assert!(
        backend
            .upsert_runtime_provider_config(&nonce_without_blob)
            .await
            .is_err()
    );
    // Verify the database-level CHECK constraint rejects raw SQL unpaired inserts directly.
    assert!(
        sqlx::query(
            "INSERT INTO runtime_provider_configs (org_id, runtime_kind, mode, encrypted_secret_blob, secret_nonce) \
             VALUES ($1, 'codex', 'external_ws', $2, NULL)"
        )
        .bind(org_id.as_str())
        .bind(&ct)
        .execute(db.repos().pool())
        .await
        .is_err(),
        "DB CHECK must reject (Some(blob), None)"
    );
    assert!(
        sqlx::query(
            "INSERT INTO runtime_provider_configs (org_id, runtime_kind, mode, encrypted_secret_blob, secret_nonce) \
             VALUES ($1, 'codex', 'external_ws', NULL, $2)"
        )
        .bind(org_id.as_str())
        .bind(&nonce)
        .execute(db.repos().pool())
        .await
        .is_err(),
        "DB CHECK must reject (None, Some(nonce))"
    );

    db.cleanup().await;
}

#[tokio::test]
async fn postgres_mutate_agent_config_team_reassignment_enforces_org_and_active_lock() {
    let Some(db) = TestDb::setup().await else {
        return;
    };

    use dispatch_server::owner::backend::{AgentConfigMutation, OwnerBackend as _};
    use dispatch_server::owner::{OwnerError, PostgresOwnerBackend};

    let repos = db.repos();
    let backend = PostgresOwnerBackend::new(repos.clone());
    let now = Utc::now();

    let org_a = OrgId::new("org_pg_team_a").unwrap();
    let org_b = OrgId::new("org_pg_team_b").unwrap();
    let team_core = TeamId::new("team_pg_core").unwrap();
    let team_platform = TeamId::new("team_pg_platform").unwrap();
    let team_other_org = TeamId::new("team_pg_other_org").unwrap();
    let agent_a = AgentId::new("agt_pg_team_a").unwrap();
    let prod_a = ProductId::new("prod_pg_team_a").unwrap();
    let proj_a = ProjectId::new("proj_pg_team_a").unwrap();
    let ticket_a = TicketId::new("tkt_pg_team_a").unwrap();

    repos
        .roster()
        .create_organization(&Organization::new(org_a.clone(), "Team Org A", "team-a").unwrap())
        .await
        .unwrap();
    repos
        .roster()
        .create_organization(&Organization::new(org_b.clone(), "Team Org B", "team-b").unwrap())
        .await
        .unwrap();
    repos
        .roster()
        .create_team(&Team::new(team_core.clone(), org_a.clone(), "Core", "COR").unwrap())
        .await
        .unwrap();
    repos
        .roster()
        .create_team(&Team::new(team_platform.clone(), org_a.clone(), "Platform", "PLT").unwrap())
        .await
        .unwrap();
    repos
        .roster()
        .create_team(&Team::new(team_other_org.clone(), org_b.clone(), "Other", "OTH").unwrap())
        .await
        .unwrap();
    backend
        .create_agent(
            &Agent::new(
                agent_a.clone(),
                org_a.clone(),
                team_core.clone(),
                "Reassignable Agent",
                "engineer",
                RuntimeKind::Codex,
            )
            .unwrap(),
            None,
            None,
        )
        .await
        .expect("create agent_a");

    // 1. Same-org team reassignment succeeds and persists in Postgres.
    assert!(
        backend
            .mutate_agent_config(
                &org_a,
                &agent_a,
                &AgentConfigMutation {
                    team_id: Some(team_platform.clone()),
                    ..Default::default()
                },
            )
            .await
            .expect("same-org team reassignment should succeed")
    );
    let reassigned = backend
        .get_agent(&org_a, &agent_a)
        .await
        .unwrap()
        .expect("agent exists");
    assert_eq!(reassigned.team_id(), &team_platform);

    // 2. Cross-org and nonexistent team_id return OwnerError::NotFound.
    assert!(matches!(
        backend
            .mutate_agent_config(
                &org_a,
                &agent_a,
                &AgentConfigMutation {
                    team_id: Some(team_other_org),
                    ..Default::default()
                },
            )
            .await,
        Err(OwnerError::NotFound(_))
    ));
    assert!(matches!(
        backend
            .mutate_agent_config(
                &org_a,
                &agent_a,
                &AgentConfigMutation {
                    team_id: Some(TeamId::new("team_pg_missing").unwrap()),
                    ..Default::default()
                },
            )
            .await,
        Err(OwnerError::NotFound(_))
    ));

    // 3. Active execution locks team_id reassignment with OwnerError::Conflict, while rename works.
    repos
        .policy()
        .upsert_product(&sample_product(&org_a, &prod_a))
        .await
        .unwrap();
    repos
        .policy()
        .upsert_product_policy(&sample_product_policy(&org_a, &prod_a))
        .await
        .unwrap();
    repos
        .work()
        .create_project(&ProjectRecord {
            id: proj_a.clone(),
            org_id: org_a.clone(),
            product_id: prod_a.clone(),
            title: "Team Lock Project".to_string(),
            description: String::new(),
            status: ProjectStatus::Active,
            usage: ProjectUsage::default(),
            created_at: now,
            updated_at: now,
        })
        .await
        .unwrap();
    repos
        .work()
        .create_ticket(&TicketRecord {
            id: ticket_a.clone(),
            org_id: org_a.clone(),
            product_id: prod_a.clone(),
            project_id: proj_a.clone(),
            parent_ticket_id: None,
            assigned_agent_id: Some(agent_a.clone()),
            linear_issue_id: None,
            title: "Active Team Lock Ticket".to_string(),
            description: String::new(),
            workflow: TicketWorkflow::new(TicketStage::InProgress).unwrap(),
            created_at: now,
            updated_at: now,
        })
        .await
        .unwrap();
    let active_run = ExecutionRecord::from_persisted(
        ExecutionId::new("run_pg_team_lock").unwrap(),
        org_a.clone(),
        proj_a,
        ticket_a,
        vec![],
        agent_a.clone(),
        None,
        ExecutionOutcome::Running,
        None,
        None,
        None,
    )
    .unwrap();
    repos
        .work()
        .insert_execution_run(&active_run)
        .await
        .unwrap();

    assert!(matches!(
        backend
            .mutate_agent_config(
                &org_a,
                &agent_a,
                &AgentConfigMutation {
                    team_id: Some(team_core),
                    ..Default::default()
                },
            )
            .await,
        Err(OwnerError::Conflict(_))
    ));
    assert!(
        backend
            .mutate_agent_config(
                &org_a,
                &agent_a,
                &AgentConfigMutation {
                    name: Some("Renamed While Active".to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect("renaming while active should still succeed")
    );

    db.cleanup().await;
}

#[tokio::test]
async fn postgres_chat_pagination_and_exclude_historical_deltas() {
    let Some(db) = TestDb::setup().await else {
        return;
    };

    use dispatch_core::{
        ChatMessageId, ChatMessageRole, ChatMessageStatus, ChatScopeKind, ChatSessionId,
        ChatTurnId, ChatTurnMode, ChatTurnStatus,
    };
    use dispatch_server::owner::PostgresOwnerBackend;
    use dispatch_server::owner::backend::{
        AppendChatEventInput, AppendChatMessageInput, CompleteChatTurnInput, EnqueueChatTurnInput,
        NewChatSessionInput, OwnerBackend as _,
    };

    let repos = db.repos();
    let backend = PostgresOwnerBackend::new(repos.clone());

    let org_id = OrgId::new("org_pg_chat_page").unwrap();
    let team_id = TeamId::new("team_pg_chat_page").unwrap();
    let agent_id = AgentId::new("agt_pg_chat_page").unwrap();
    let sid = ChatSessionId::new("chat_pg_page_1").unwrap();

    repos
        .roster()
        .create_organization(
            &Organization::new(org_id.clone(), "PG Chat Page Org", "pg-chat-page").unwrap(),
        )
        .await
        .unwrap();
    repos
        .roster()
        .create_team(&Team::new(team_id.clone(), org_id.clone(), "Core", "COR").unwrap())
        .await
        .unwrap();
    backend
        .create_agent(
            &Agent::new(
                agent_id.clone(),
                org_id.clone(),
                team_id.clone(),
                "PG Chat Agent",
                "engineer",
                RuntimeKind::Codex,
            )
            .unwrap(),
            None,
            None,
        )
        .await
        .unwrap();

    backend
        .create_chat_session(&NewChatSessionInput {
            id: sid.clone(),
            org_id: org_id.clone(),
            agent_id: agent_id.clone(),
            scope_kind: ChatScopeKind::Workspace,
            product_id: None,
            project_id: None,
            ticket_id: None,
            title: "PG Paginated Session".into(),
            pinned: false,
            repository: None,
            base_ref: None,
            autonomy_override: None,
        })
        .await
        .unwrap();

    // Turn 1 (completed with historical delta_text + tool event) -> messages seq 1, 2.
    let t1 = ChatTurnId::new("turn_pg_p1").unwrap();
    backend
        .enqueue_chat_turn(&EnqueueChatTurnInput {
            turn_id: t1.clone(),
            owner_message_id: ChatMessageId::new("cmsg_pg_p1").unwrap(),
            org_id: org_id.clone(),
            session_id: sid.clone(),
            mode: ChatTurnMode::Send,
            initial_status: ChatTurnStatus::Queued,
            content: "Msg 1".into(),
        })
        .await
        .unwrap();
    backend
        .claim_next_queued_chat_turn(&org_id, &sid)
        .await
        .unwrap();
    backend
        .append_chat_event(&AppendChatEventInput {
            org_id: org_id.clone(),
            session_id: sid.clone(),
            turn_id: Some(t1.clone()),
            event_type: "delta_text".into(),
            payload_json: serde_json::json!({ "delta": "old delta" }),
            mark_needs_attention: false,
        })
        .await
        .unwrap();
    backend
        .append_chat_event(&AppendChatEventInput {
            org_id: org_id.clone(),
            session_id: sid.clone(),
            turn_id: Some(t1.clone()),
            event_type: "tool_call_started".into(),
            payload_json: serde_json::json!({ "call_id": "c_pg_1" }),
            mark_needs_attention: false,
        })
        .await
        .unwrap();
    backend
        .complete_chat_turn(&CompleteChatTurnInput {
            org_id: org_id.clone(),
            session_id: sid.clone(),
            turn_id: t1.clone(),
            status: ChatTurnStatus::Completed,
            agent_message: Some(AppendChatMessageInput {
                id: ChatMessageId::new("cmsg_pg_p2").unwrap(),
                org_id: org_id.clone(),
                session_id: sid.clone(),
                role: ChatMessageRole::Agent,
                content: "Reply 1".into(),
                model: Some("gpt-5".into()),
                status: ChatMessageStatus::Completed,
            }),
            checkpoint_ref: None,
            error_summary: None,
            mark_needs_attention: false,
        })
        .await
        .unwrap();

    // Turn 2 (actively running with live delta_text) -> message seq 3.
    let t2 = ChatTurnId::new("turn_pg_p2").unwrap();
    backend
        .enqueue_chat_turn(&EnqueueChatTurnInput {
            turn_id: t2.clone(),
            owner_message_id: ChatMessageId::new("cmsg_pg_p3").unwrap(),
            org_id: org_id.clone(),
            session_id: sid.clone(),
            mode: ChatTurnMode::Send,
            initial_status: ChatTurnStatus::Queued,
            content: "Msg 2".into(),
        })
        .await
        .unwrap();
    backend
        .claim_next_queued_chat_turn(&org_id, &sid)
        .await
        .unwrap();
    let active_delta = backend
        .append_chat_event(&AppendChatEventInput {
            org_id: org_id.clone(),
            session_id: sid.clone(),
            turn_id: Some(t2.clone()),
            event_type: "delta_text".into(),
            payload_json: serde_json::json!({ "delta": "live delta" }),
            mark_needs_attention: false,
        })
        .await
        .unwrap();

    let (page1, has_more1) = backend
        .list_chat_messages_page(&org_id, &sid, 2, None)
        .await
        .unwrap();
    assert!(has_more1);
    assert_eq!(page1.iter().map(|m| m.seq).collect::<Vec<_>>(), vec![2, 3]);

    let (page2, has_more2) = backend
        .list_chat_messages_page(&org_id, &sid, 2, Some(2))
        .await
        .unwrap();
    assert!(!has_more2);
    assert_eq!(page2.iter().map(|m| m.seq).collect::<Vec<_>>(), vec![1]);

    let (tpage1, thas_more1) = backend
        .list_chat_turns_page(&org_id, &sid, 1, None)
        .await
        .unwrap();
    assert!(thas_more1);
    assert_eq!(
        tpage1.iter().map(|t| t.turn_seq).collect::<Vec<_>>(),
        vec![2]
    );

    let (tpage2, thas_more2) = backend
        .list_chat_turns_page(&org_id, &sid, 1, Some(2))
        .await
        .unwrap();
    assert!(!thas_more2);
    assert_eq!(
        tpage2.iter().map(|t| t.turn_seq).collect::<Vec<_>>(),
        vec![1]
    );

    let (filtered, max_seq) = backend
        .list_chat_events_since_filtered(&org_id, &sid, 0, true)
        .await
        .unwrap();
    assert_eq!(max_seq, active_delta.seq);
    assert!(
        !filtered
            .iter()
            .any(|e| e.event_type == "delta_text" && e.turn_id.as_ref() == Some(&t1))
    );
    assert!(
        filtered
            .iter()
            .any(|e| e.event_type == "tool_call_started" && e.turn_id.as_ref() == Some(&t1))
    );
    assert!(
        filtered
            .iter()
            .any(|e| e.event_type == "delta_text" && e.turn_id.as_ref() == Some(&t2))
    );

    // Pending approval cards keep `needs_attention = true` across `mark_chat_session_read`
    // and clear cleanly once resolved.
    let prod_id = ProductId::new("prod_pg_chat_page").unwrap();
    repos
        .policy()
        .upsert_product(&sample_product(&org_id, &prod_id))
        .await
        .unwrap();
    repos
        .policy()
        .upsert_product_policy(&sample_product_policy(&org_id, &prod_id))
        .await
        .unwrap();
    let approval_card_id = DecisionCardId::new("card_pg_chat_pend").unwrap();
    let approval_card = DecisionCard::new(
        approval_card_id.clone(),
        org_id.clone(),
        prod_id.clone(),
        "Approve local check",
        DecisionCardKind::ClarificationQuestion {
            question: "Run local check?".into(),
            options: vec!["Approve action".into(), "Reject action".into()],
        },
    )
    .unwrap();
    backend
        .create_decision_card_with_metadata(
            &approval_card,
            &serde_json::json!({
                "chat_approval": {
                    "session_id": sid.as_str(),
                    "turn_id": t2.as_str(),
                    "action": "run_tests"
                }
            }),
        )
        .await
        .unwrap();

    let read_while_pending = backend
        .mark_chat_session_read(&org_id, &sid, Some(active_delta.seq))
        .await
        .unwrap()
        .expect("session exists");
    assert_eq!(read_while_pending.last_read_seq, active_delta.seq);
    assert_eq!(read_while_pending.pending_approval_count, 1);
    assert!(
        read_while_pending.needs_attention,
        "mark_chat_session_read must preserve needs_attention while pending_approval_count > 0"
    );

    backend
        .resolve_decision_card_atomic(
            &org_id,
            &approval_card_id,
            &dispatch_server::owner::backend::ResolveDecisionCardInput {
                action: dispatch_server::owner::InboxResolutionAction::Accept,
                selected_option: None,
                note: None,
                terminal_outcome: None,
                operator_id: "owner".into(),
            },
        )
        .await
        .unwrap();

    let read_after_resolve = backend
        .mark_chat_session_read(&org_id, &sid, Some(active_delta.seq))
        .await
        .unwrap()
        .expect("session exists");
    assert_eq!(read_after_resolve.pending_approval_count, 0);
    assert!(
        !read_after_resolve.needs_attention,
        "mark_chat_session_read must clear needs_attention once pending approvals are resolved"
    );

    db.cleanup().await;
}

#[tokio::test]
async fn postgres_migration_0014_linked_hosts_and_agent_auth_roundtrip() {
    let Some(db) = TestDb::setup().await else {
        return;
    };

    use dispatch_server::owner::PostgresOwnerBackend;
    use dispatch_server::owner::backend::OwnerBackend as _;

    let repos = db.repos();
    let backend = PostgresOwnerBackend::new(repos.clone());

    let org_id = OrgId::new("org_pg_0014").unwrap();
    let team_id = TeamId::new("team_pg_0014").unwrap();
    let agent_id = AgentId::new("agent_pg_0014").unwrap();

    repos
        .roster()
        .create_organization(
            &Organization::new(org_id.clone(), "PG 0014 Org", "pg-0014-org").unwrap(),
        )
        .await
        .unwrap();
    repos
        .roster()
        .create_team(&Team::new(team_id.clone(), org_id.clone(), "Core", "COR").unwrap())
        .await
        .unwrap();

    // 1. Pairing token creation + atomic single-use consumption creating linked_hosts row.
    let now = Utc::now();
    let pair_hash = dispatch_server::hosts::hash_pairing_token("dpair_pg_secret_1");
    let host_hash = dispatch_server::hosts::hash_host_bearer_token("dhost_pg_secret_1");
    let host_id = HostId::new("host_pg_remote_1").unwrap();

    backend
        .create_host_pairing_token(&dispatch_server::owner::backend::HostPairingTokenRecord {
            id: "hpair_pg_1".to_string(),
            org_id: org_id.clone(),
            token_hash: pair_hash.clone(),
            label: Some("PG Remote Host".to_string()),
            expires_at: now + chrono::Duration::minutes(10),
            consumed_at: None,
            consumed_host_id: None,
            created_at: now,
        })
        .await
        .unwrap();

    let created = backend
        .consume_host_pairing_token_and_create_host(
            &dispatch_server::owner::backend::ConsumeHostPairingInput {
                pairing_token_hash: pair_hash.clone(),
                now,
                host_id: host_id.clone(),
                requested_name: None,
                host_token_hash: host_hash.clone(),
                hostname: Some("worker-pg.local".to_string()),
                os: Some("linux".to_string()),
                arch: Some("x86_64".to_string()),
                daemon_version: Some("0.1.0".to_string()),
                installed_runtimes_json: serde_json::json!({"codex": true, "antigravity": true}),
            },
        )
        .await
        .unwrap();
    assert_eq!(created.id, host_id);
    assert_eq!(created.name, "PG Remote Host");
    assert_eq!(created.max_concurrent_runs, None);

    // 1b. Update remote host name + max_concurrent_runs, and verify multi-org `host_local`
    //     persistence via composite PRIMARY KEY (org_id, id) + DB CHECK (>= 1).
    let updated_remote = backend
        .update_linked_host(&dispatch_server::owner::backend::UpdateLinkedHostInput {
            org_id: org_id.clone(),
            host_id: host_id.clone(),
            name: Some("PG Remote Host Renamed".to_string()),
            max_concurrent_runs: Some(Some(3)),
        })
        .await
        .unwrap()
        .expect("remote host updated");
    assert_eq!(updated_remote.name, "PG Remote Host Renamed");
    assert_eq!(updated_remote.max_concurrent_runs, Some(3));

    let cleared_remote = backend
        .update_linked_host(&dispatch_server::owner::backend::UpdateLinkedHostInput {
            org_id: org_id.clone(),
            host_id: host_id.clone(),
            name: None,
            max_concurrent_runs: Some(None),
        })
        .await
        .unwrap()
        .expect("remote host limit cleared");
    assert_eq!(cleared_remote.name, "PG Remote Host Renamed");
    assert_eq!(cleared_remote.max_concurrent_runs, None);

    let local_org_a = backend
        .update_linked_host(&dispatch_server::owner::backend::UpdateLinkedHostInput {
            org_id: org_id.clone(),
            host_id: HostId::local(),
            name: None,
            max_concurrent_runs: Some(Some(1)),
        })
        .await
        .unwrap()
        .expect("host_local upserted for org A");
    assert_eq!(local_org_a.max_concurrent_runs, Some(1));
    assert_eq!(local_org_a.kind, "local");

    let org_b = OrgId::new("org_pg_0014_b").unwrap();
    repos
        .roster()
        .create_organization(
            &Organization::new(org_b.clone(), "PG 0014 Org B", "pg-0014-org-b").unwrap(),
        )
        .await
        .unwrap();
    let local_org_b = backend
        .update_linked_host(&dispatch_server::owner::backend::UpdateLinkedHostInput {
            org_id: org_b.clone(),
            host_id: HostId::local(),
            name: None,
            max_concurrent_runs: Some(Some(4)),
        })
        .await
        .unwrap()
        .expect("host_local upserted independently for org B without PK collision");
    assert_eq!(local_org_b.max_concurrent_runs, Some(4));
    assert_eq!(
        backend
            .get_linked_host(&org_id, &HostId::local())
            .await
            .unwrap()
            .and_then(|h| h.max_concurrent_runs),
        Some(1)
    );
    let renamed_local = backend
        .update_linked_host(&dispatch_server::owner::backend::UpdateLinkedHostInput {
            org_id: org_id.clone(),
            host_id: HostId::local(),
            name: Some("Primary Server".to_string()),
            max_concurrent_runs: None,
        })
        .await
        .unwrap()
        .expect("host_local renamed for org A");
    assert_eq!(renamed_local.name, "Primary Server");
    assert_eq!(renamed_local.max_concurrent_runs, Some(1));
    assert_eq!(
        backend
            .get_linked_host(&org_b, &HostId::local())
            .await
            .unwrap()
            .map(|h| h.name),
        Some("Local Host".to_string()),
        "renaming host_local for org A must not affect org B"
    );
    let check_zero_err = sqlx::query(
        "UPDATE linked_hosts SET max_concurrent_runs = 0 WHERE org_id = $1 AND id = $2",
    )
    .bind(org_id.as_str())
    .bind(HostId::local().as_str())
    .execute(repos.pool())
    .await;
    assert!(
        check_zero_err.is_err(),
        "DB CHECK constraint must reject max_concurrent_runs = 0"
    );

    // Replaying the same pairing token MUST fail with OwnerError::Unauthorized!
    let replay_err = backend
        .consume_host_pairing_token_and_create_host(
            &dispatch_server::owner::backend::ConsumeHostPairingInput {
                pairing_token_hash: pair_hash,
                now,
                host_id: HostId::new("host_pg_remote_2").unwrap(),
                requested_name: None,
                host_token_hash: dispatch_server::hosts::hash_host_bearer_token("dhost_pg_2"),
                hostname: None,
                os: None,
                arch: None,
                daemon_version: None,
                installed_runtimes_json: serde_json::json!({}),
            },
        )
        .await;
    assert!(matches!(
        replay_err,
        Err(dispatch_server::owner::OwnerError::Unauthorized(_))
    ));

    // Expired pairing token MUST fail with OwnerError::Unauthorized!
    let expired_hash = dispatch_server::hosts::hash_pairing_token("dpair_pg_expired");
    backend
        .create_host_pairing_token(&dispatch_server::owner::backend::HostPairingTokenRecord {
            id: "hpair_pg_expired".to_string(),
            org_id: org_id.clone(),
            token_hash: expired_hash.clone(),
            label: Some("Expired Host".to_string()),
            expires_at: now - chrono::Duration::minutes(1),
            consumed_at: None,
            consumed_host_id: None,
            created_at: now - chrono::Duration::minutes(11),
        })
        .await
        .unwrap();
    let expired_err = backend
        .consume_host_pairing_token_and_create_host(
            &dispatch_server::owner::backend::ConsumeHostPairingInput {
                pairing_token_hash: expired_hash,
                now,
                host_id: HostId::new("host_pg_remote_exp").unwrap(),
                requested_name: None,
                host_token_hash: dispatch_server::hosts::hash_host_bearer_token("dhost_pg_exp"),
                hostname: None,
                os: None,
                arch: None,
                daemon_version: None,
                installed_runtimes_json: serde_json::json!({}),
            },
        )
        .await;
    assert!(matches!(
        expired_err,
        Err(dispatch_server::owner::OwnerError::Unauthorized(_))
    ));

    // 2. Create agent bound to remote host + upsert agent_harness_auth with 12-byte nonce check.
    let agent = Agent::new_with_host(
        agent_id.clone(),
        org_id.clone(),
        team_id.clone(),
        "PG Remote Codex",
        "Engineer",
        RuntimeKind::Codex,
        host_id.clone(),
    )
    .unwrap();
    backend.create_agent(&agent, None, None).await.unwrap();

    // Malformed nonce (8 bytes instead of 12) MUST be rejected with BadRequest!
    let bad_nonce_err = backend
        .upsert_agent_harness_auth(&dispatch_server::owner::backend::AgentHarnessAuthRecord {
            agent_id: agent_id.clone(),
            org_id: org_id.clone(),
            runtime_kind: RuntimeKind::Codex,
            mode: "cloud_api".to_string(),
            config_json: serde_json::json!({}),
            encrypted_secret_blob: Some(vec![1, 2, 3, 4]),
            secret_nonce: Some(vec![0u8; 8]),
            account_hint: None,
            last_verified_at: None,
            last_status: Some("connected".to_string()),
            last_error: None,
            created_at: now,
            updated_at: now,
        })
        .await;
    assert!(matches!(
        bad_nonce_err,
        Err(dispatch_server::owner::OwnerError::BadRequest(_))
    ));

    // Missing agent FK MUST map to OwnerError::NotFound!
    let missing_agent_err = backend
        .upsert_agent_harness_auth(&dispatch_server::owner::backend::AgentHarnessAuthRecord {
            agent_id: AgentId::new("agent_pg_nonexistent").unwrap(),
            org_id: org_id.clone(),
            runtime_kind: RuntimeKind::Codex,
            mode: "managed_local".to_string(),
            config_json: serde_json::json!({}),
            encrypted_secret_blob: None,
            secret_nonce: None,
            account_hint: None,
            last_verified_at: None,
            last_status: None,
            last_error: None,
            created_at: now,
            updated_at: now,
        })
        .await;
    assert!(matches!(
        missing_agent_err,
        Err(dispatch_server::owner::OwnerError::NotFound(_))
    ));

    // Valid 12-byte nonce + ciphertext round-trips cleanly!
    let saved_auth = backend
        .upsert_agent_harness_auth(&dispatch_server::owner::backend::AgentHarnessAuthRecord {
            agent_id: agent_id.clone(),
            org_id: org_id.clone(),
            runtime_kind: RuntimeKind::Codex,
            mode: "managed_local".to_string(),
            config_json: serde_json::json!({}),
            encrypted_secret_blob: Some(vec![9, 8, 7, 6]),
            secret_nonce: Some(vec![42u8; 12]),
            account_hint: Some("pg-agent@example.com".to_string()),
            last_verified_at: Some(now),
            last_status: Some("connected".to_string()),
            last_error: None,
            created_at: now,
            updated_at: now,
        })
        .await
        .unwrap();
    assert_eq!(
        saved_auth.account_hint.as_deref(),
        Some("pg-agent@example.com")
    );
    assert_eq!(saved_auth.secret_nonce.as_deref(), Some(&[42u8; 12][..]));

    // Revoking host while active agent is assigned fails with OwnerError::Conflict.
    assert!(matches!(
        backend.revoke_linked_host(&org_id, &host_id).await,
        Err(dispatch_server::owner::OwnerError::Conflict(_))
    ));

    // Disabling agent lets host revoke succeed; re-enabling onto revoked host MUST fail with BadRequest!
    backend
        .mutate_agent_config(
            &org_id,
            &agent_id,
            &dispatch_server::owner::backend::AgentConfigMutation {
                status: Some(AgentStatus::Disabled),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(backend.revoke_linked_host(&org_id, &host_id).await.unwrap());

    let reenable_err = backend
        .mutate_agent_config(
            &org_id,
            &agent_id,
            &dispatch_server::owner::backend::AgentConfigMutation {
                status: Some(AgentStatus::Active),
                ..Default::default()
            },
        )
        .await;
    assert!(matches!(
        reenable_err,
        Err(dispatch_server::owner::OwnerError::BadRequest(_))
    ));

    // Reassigning agent to host_local clears stale agent_harness_auth and succeeds!
    backend
        .mutate_agent_config(
            &org_id,
            &agent_id,
            &dispatch_server::owner::backend::AgentConfigMutation {
                host_id: Some(Some(HostId::local())),
                status: Some(AgentStatus::Active),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(
        backend
            .get_agent_harness_auth(&org_id, &agent_id)
            .await
            .unwrap()
            .is_none()
    );

    // Organization runtime model policy round-trip + enforcement on mutate_agent_config.
    let saved_policy = backend
        .upsert_org_runtime_model_policy(
            &dispatch_server::owner::backend::OrgRuntimeModelPolicyRecord {
                org_id: org_id.clone(),
                runtime_kind: RuntimeKind::Codex,
                allowed_models: vec!["gpt-5.3-codex".to_string()],
                updated_at: now,
            },
        )
        .await
        .unwrap();
    assert_eq!(saved_policy.allowed_models, vec!["gpt-5.3-codex"]);
    let fetched_policy = backend
        .get_org_runtime_model_policy(&org_id, RuntimeKind::Codex)
        .await
        .unwrap()
        .expect("policy persisted");
    assert_eq!(fetched_policy.allowed_models, vec!["gpt-5.3-codex"]);
    assert_eq!(
        backend
            .list_org_runtime_model_policies(&org_id)
            .await
            .unwrap()
            .len(),
        1
    );

    let disallowed_model_err = backend
        .mutate_agent_config(
            &org_id,
            &agent_id,
            &dispatch_server::owner::backend::AgentConfigMutation {
                model: Some(Some("o4-mini".to_string())),
                ..Default::default()
            },
        )
        .await;
    assert!(matches!(
        disallowed_model_err,
        Err(dispatch_server::owner::OwnerError::BadRequest(_))
    ));

    let clear_under_policy_err = backend
        .mutate_agent_config(
            &org_id,
            &agent_id,
            &dispatch_server::owner::backend::AgentConfigMutation {
                model: Some(None),
                ..Default::default()
            },
        )
        .await;
    assert!(matches!(
        clear_under_policy_err,
        Err(dispatch_server::owner::OwnerError::BadRequest(_))
    ));

    backend
        .mutate_agent_config(
            &org_id,
            &agent_id,
            &dispatch_server::owner::backend::AgentConfigMutation {
                model: Some(Some("gpt-5.3-codex".to_string())),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // Switching harness from Codex (pinned `gpt-5.3-codex`) to Antigravity (active allowlist)
    // without providing a new model MUST succeed and reset `model` to `None`.
    backend
        .upsert_org_runtime_model_policy(
            &dispatch_server::owner::backend::OrgRuntimeModelPolicyRecord {
                org_id: org_id.clone(),
                runtime_kind: RuntimeKind::Antigravity,
                allowed_models: vec!["gemini-2.5-pro".to_string()],
                updated_at: Utc::now(),
            },
        )
        .await
        .unwrap();
    backend
        .mutate_agent_config(
            &org_id,
            &agent_id,
            &dispatch_server::owner::backend::AgentConfigMutation {
                runtime_kind: Some(RuntimeKind::Antigravity),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let switched_meta = backend.list_agent_metadata_for_org(&org_id).await.unwrap();
    assert!(
        switched_meta
            .get(&agent_id)
            .and_then(|m| m.model.as_deref())
            .is_none(),
        "switching harness under active allowlist must reset stale model to None"
    );
    // Switch back to Codex for the remaining allowlist clear check.
    backend
        .mutate_agent_config(
            &org_id,
            &agent_id,
            &dispatch_server::owner::backend::AgentConfigMutation {
                runtime_kind: Some(RuntimeKind::Codex),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // Clearing the allowlist (`[]`) permits any model again.
    backend
        .upsert_org_runtime_model_policy(
            &dispatch_server::owner::backend::OrgRuntimeModelPolicyRecord {
                org_id: org_id.clone(),
                runtime_kind: RuntimeKind::Codex,
                allowed_models: Vec::new(),
                updated_at: Utc::now(),
            },
        )
        .await
        .unwrap();
    backend
        .mutate_agent_config(
            &org_id,
            &agent_id,
            &dispatch_server::owner::backend::AgentConfigMutation {
                model: Some(Some("o4-mini".to_string())),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    db.cleanup().await;
}

#[tokio::test]
async fn migration_0015_agent_comms_rooms_and_team_leads_postgres_parity() {
    let Some(db) = TestDb::setup().await else {
        return;
    };
    let repos = db.repos();
    let backend = dispatch_server::owner::PostgresOwnerBackend::new(repos.clone());
    use dispatch_server::owner::OwnerBackend as _;

    let org_id = OrgId::new("org_pg_comms").unwrap();
    let team_a = TeamId::new("team_pg_a").unwrap();
    let team_b = TeamId::new("team_pg_b").unwrap();
    let lead_a = AgentId::new("agent_pg_lead_a").unwrap();
    let ic_a = AgentId::new("agent_pg_ic_a").unwrap();
    let lead_b = AgentId::new("agent_pg_lead_b").unwrap();

    repos
        .roster()
        .create_organization(&Organization::new(org_id.clone(), "PG Comms", "pg-comms").unwrap())
        .await
        .unwrap();
    repos
        .roster()
        .create_team(&Team::new(team_a.clone(), org_id.clone(), "Alpha", "ALP").unwrap())
        .await
        .unwrap();
    repos
        .roster()
        .create_team(&Team::new(team_b.clone(), org_id.clone(), "Beta", "BET").unwrap())
        .await
        .unwrap();
    repos
        .roster()
        .create_agent(
            &Agent::new(
                lead_a.clone(),
                org_id.clone(),
                team_a.clone(),
                "Lead A",
                "lead",
                RuntimeKind::Codex,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    repos
        .roster()
        .create_agent(
            &Agent::new(
                ic_a.clone(),
                org_id.clone(),
                team_a.clone(),
                "IC A",
                "engineer",
                RuntimeKind::Codex,
            )
            .unwrap()
            .with_manager(lead_a.clone())
            .unwrap(),
        )
        .await
        .unwrap();
    repos
        .roster()
        .create_agent(
            &Agent::new(
                lead_b.clone(),
                org_id.clone(),
                team_b.clone(),
                "Lead B",
                "lead",
                RuntimeKind::Codex,
            )
            .unwrap(),
        )
        .await
        .unwrap();

    // 1. Set team leads via mutate_team and reject cross-team lead.
    let cross_lead = backend
        .mutate_team(
            &org_id,
            &team_a,
            &dispatch_server::owner::backend::TeamMutation {
                name: None,
                lead_agent_id: Some(Some(lead_b.clone())),
            },
        )
        .await;
    assert!(matches!(
        cross_lead,
        Err(dispatch_server::owner::OwnerError::BadRequest(_))
    ));

    let updated_a = backend
        .mutate_team(
            &org_id,
            &team_a,
            &dispatch_server::owner::backend::TeamMutation {
                name: None,
                lead_agent_id: Some(Some(lead_a.clone())),
            },
        )
        .await
        .unwrap()
        .expect("team_a exists");
    assert_eq!(updated_a.lead_agent_id(), Some(&lead_a));

    // 2. Reporting cycle via mutate_agent_config is rejected.
    let cycle_err = backend
        .mutate_agent_config(
            &org_id,
            &lead_a,
            &dispatch_server::owner::backend::AgentConfigMutation {
                reports_to: Some(Some(ic_a.clone())),
                ..Default::default()
            },
        )
        .await;
    assert!(matches!(
        cycle_err,
        Err(dispatch_server::owner::OwnerError::BadRequest(_))
    ));

    // 3. Create room, append message, enqueue turns, claim turn, auto-pause at limit, continue +10, close.
    let now = Utc::now();
    let room_id = dispatch_core::RoomId::new("room_pg_001").unwrap();
    let (room, parts) = backend
        .create_comms_room(&dispatch_server::owner::backend::NewCommsRoomInput {
            room: dispatch_server::owner::backend::CommsRoomRecord {
                id: room_id.clone(),
                org_id: org_id.clone(),
                title: "PG Sync Room".to_string(),
                topic: "Verify 0015 persistence".to_string(),
                kind: dispatch_core::CommsRoomKind::CrossTeam,
                status: dispatch_core::CommsRoomStatus::Active,
                pause_reason: None,
                created_by_agent_id: Some(lead_a.clone()),
                created_by_owner: false,
                parent_chat_session_id: None,
                product_id: None,
                project_id: None,
                ticket_id: None,
                turn_count: 0,
                turn_limit: 1,
                escalation_card_id: None,
                created_at: now,
                updated_at: now,
                closed_at: None,
            },
            participants: vec![
                dispatch_server::owner::backend::CommsParticipantRecord {
                    room_id: room_id.clone(),
                    agent_id: lead_a.clone(),
                    org_id: org_id.clone(),
                    invited_by_agent_id: None,
                    invited_by_owner: false,
                    joined_at: now,
                },
                dispatch_server::owner::backend::CommsParticipantRecord {
                    room_id: room_id.clone(),
                    agent_id: lead_b.clone(),
                    org_id: org_id.clone(),
                    invited_by_agent_id: Some(lead_a.clone()),
                    invited_by_owner: false,
                    joined_at: now,
                },
            ],
        })
        .await
        .unwrap();
    assert_eq!(room.id, room_id);
    assert_eq!(parts.len(), 2);

    let msg_id = dispatch_core::RoomMessageId::new("rmsg_pg_001").unwrap();
    let (_, msg) = backend
        .append_comms_message(&dispatch_server::owner::backend::AppendCommsMessageInput {
            id: msg_id.clone(),
            org_id: org_id.clone(),
            room_id: room_id.clone(),
            sender_kind: dispatch_core::CommsMessageSenderKind::Agent,
            sender_agent_id: Some(lead_a.clone()),
            turn_id: None,
            content: "Please review.".to_string(),
            mentioned_agent_ids: vec![lead_b.clone()],
            model: None,
            tool_summary_json: None,
            resume_from_owner_input: false,
            expected_escalation_card_id: None,
            require_no_escalation_card: false,
            allow_non_active_for_close: false,
            delivery_events: Vec::new(),
        })
        .await
        .unwrap();
    assert_eq!(msg.seq, 1);

    let turn1_id = dispatch_core::RoomTurnId::new("rturn_pg_001").unwrap();
    let turn2_id = dispatch_core::RoomTurnId::new("rturn_pg_002").unwrap();
    backend
        .enqueue_comms_turns(&[
            dispatch_server::owner::backend::EnqueueCommsTurnInput {
                id: turn1_id.clone(),
                org_id: org_id.clone(),
                room_id: room_id.clone(),
                target_agent_id: lead_b.clone(),
                triggered_by_message_id: msg_id.clone(),
            },
            dispatch_server::owner::backend::EnqueueCommsTurnInput {
                id: turn2_id.clone(),
                org_id: org_id.clone(),
                room_id: room_id.clone(),
                target_agent_id: lead_a.clone(),
                triggered_by_message_id: msg_id,
            },
        ])
        .await
        .unwrap();

    // First claim succeeds (turn_count 0 -> 1 == turn_limit).
    let claimed = backend
        .claim_next_queued_comms_turn(&org_id, &room_id)
        .await
        .unwrap();
    assert!(matches!(
        claimed,
        dispatch_server::owner::backend::ClaimNextCommsTurnResult::Claimed { .. }
    ));

    backend
        .complete_comms_turn(&dispatch_server::owner::backend::CompleteCommsTurnInput {
            org_id: org_id.clone(),
            room_id: room_id.clone(),
            turn_id: turn1_id.clone(),
            status: dispatch_core::CommsTurnStatus::Completed,
            error_message: None,
        })
        .await
        .unwrap();

    // Second claim hits turn_limit=1 and auto-pauses the room.
    let limited = backend
        .claim_next_queued_comms_turn(&org_id, &room_id)
        .await
        .unwrap();
    assert!(matches!(
        limited,
        dispatch_server::owner::backend::ClaimNextCommsTurnResult::TurnLimitReached { .. }
    ));

    // Continue extends limit by +10 (1 -> 11) and allows claiming turn 2.
    let continued = backend
        .continue_comms_room(&org_id, &room_id, 10)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(continued.turn_limit, 11);
    assert_eq!(continued.status, dispatch_core::CommsRoomStatus::Active);

    // Verify delta_text filtering and pruning preserve monotonic seq and exclude historical deltas.
    backend
        .append_comms_event(&dispatch_server::owner::backend::AppendCommsEventInput {
            org_id: org_id.clone(),
            room_id: room_id.clone(),
            turn_id: Some(turn1_id.clone()),
            event_type: "delta_text".to_string(),
            payload_json: serde_json::json!({ "delta": "chunk1" }),
        })
        .await
        .unwrap();
    backend
        .append_comms_event(&dispatch_server::owner::backend::AppendCommsEventInput {
            org_id: org_id.clone(),
            room_id: room_id.clone(),
            turn_id: Some(turn1_id.clone()),
            event_type: "turn_completed".to_string(),
            payload_json: serde_json::json!({ "status": "completed" }),
        })
        .await
        .unwrap();
    backend
        .append_comms_event(&dispatch_server::owner::backend::AppendCommsEventInput {
            org_id: org_id.clone(),
            room_id: room_id.clone(),
            turn_id: Some(turn2_id.clone()),
            event_type: "delta_text".to_string(),
            payload_json: serde_json::json!({ "delta": "active_chunk" }),
        })
        .await
        .unwrap();

    // Filtered detail query excludes delta_text for completed turn1 while retaining queued/active turn2.
    let filtered = backend
        .list_comms_events_filtered(&org_id, &room_id, 0, true, 10)
        .await
        .unwrap();
    assert_eq!(filtered.len(), 2);
    assert_eq!(filtered[0].event_type, "turn_completed");
    assert_eq!(filtered[1].event_type, "delta_text");
    assert_eq!(filtered[1].turn_id.as_ref(), Some(&turn2_id));

    // Append >200 non-delta historical events and >200 active-turn delta_text events to verify
    // `limit` (200) bounds ONLY historical non-delta events while ALL active-turn deltas survive
    // un-truncated and merged in ascending seq order.
    for i in 0..210 {
        backend
            .append_comms_event(&dispatch_server::owner::backend::AppendCommsEventInput {
                org_id: org_id.clone(),
                room_id: room_id.clone(),
                turn_id: None,
                event_type: "message_posted".to_string(),
                payload_json: serde_json::json!({ "idx": i }),
            })
            .await
            .unwrap();
    }
    for i in 0..225 {
        backend
            .append_comms_event(&dispatch_server::owner::backend::AppendCommsEventInput {
                org_id: org_id.clone(),
                room_id: room_id.clone(),
                turn_id: Some(turn2_id.clone()),
                event_type: "delta_text".to_string(),
                payload_json: serde_json::json!({ "delta": format!("pg_chunk_{i}") }),
            })
            .await
            .unwrap();
    }
    let detail_filtered = backend
        .list_comms_events_filtered(&org_id, &room_id, 0, true, 200)
        .await
        .unwrap();
    let pg_non_deltas: Vec<_> = detail_filtered
        .iter()
        .filter(|e| e.event_type != "delta_text")
        .collect();
    let pg_active_deltas: Vec<_> = detail_filtered
        .iter()
        .filter(|e| e.event_type == "delta_text")
        .collect();
    assert_eq!(
        pg_non_deltas.len(),
        200,
        "historical non-delta events must stay bounded at limit (200)"
    );
    assert_eq!(
        pg_active_deltas.len(),
        226,
        "all 226 active-turn delta_text rows (1 initial + 225) must be preserved un-truncated"
    );
    assert!(
        pg_active_deltas
            .iter()
            .all(|e| e.turn_id.as_ref() == Some(&turn2_id)),
        "completed-turn delta_text must remain excluded"
    );
    assert!(
        detail_filtered.windows(2).all(|w| w[0].seq < w[1].seq),
        "merged filtered events must be ordered strictly ascending by seq"
    );
    let last_detail_seq = detail_filtered.last().unwrap().seq;

    // Targeted latest `approval_resolved` query finds an early event even past >200 later events
    // and returns the highest-seq matching row for a card.
    let target_card = dispatch_core::DecisionCardId::new("card_pg_latest_approval").unwrap();
    let other_card = dispatch_core::DecisionCardId::new("card_pg_other_approval").unwrap();
    let first_resolved = backend
        .append_comms_event(&dispatch_server::owner::backend::AppendCommsEventInput {
            org_id: org_id.clone(),
            room_id: room_id.clone(),
            turn_id: Some(turn2_id.clone()),
            event_type: "approval_resolved".to_string(),
            payload_json: serde_json::json!({
                "decision_card_id": target_card.as_str(),
                "approved": true,
                "resolution": "approved",
            }),
        })
        .await
        .unwrap();
    let _other_resolved = backend
        .append_comms_event(&dispatch_server::owner::backend::AppendCommsEventInput {
            org_id: org_id.clone(),
            room_id: room_id.clone(),
            turn_id: Some(turn2_id.clone()),
            event_type: "approval_resolved".to_string(),
            payload_json: serde_json::json!({
                "decision_card_id": other_card.as_str(),
                "approved": false,
                "resolution": "rejected",
            }),
        })
        .await
        .unwrap();
    let second_resolved = backend
        .append_comms_event(&dispatch_server::owner::backend::AppendCommsEventInput {
            org_id: org_id.clone(),
            room_id: room_id.clone(),
            turn_id: Some(turn2_id.clone()),
            event_type: "approval_resolved".to_string(),
            payload_json: serde_json::json!({
                "decision_card_id": target_card.as_str(),
                "approved": false,
                "resolution": "cancelled",
            }),
        })
        .await
        .unwrap();
    assert!(second_resolved.seq > first_resolved.seq);
    let latest_for_target = backend
        .get_latest_comms_approval_resolved_event(&org_id, &room_id, &target_card)
        .await
        .unwrap()
        .expect("latest approval_resolved event must be found");
    assert_eq!(latest_for_target.seq, second_resolved.seq);
    assert_eq!(latest_for_target.payload_json["resolution"], "cancelled");
    assert!(
        backend
            .get_latest_comms_approval_resolved_event(
                &org_id,
                &room_id,
                &dispatch_core::DecisionCardId::new("card_pg_missing").unwrap(),
            )
            .await
            .unwrap()
            .is_none()
    );

    // Pruning turn1 deltas removes only turn1's delta_text row and keeps seq monotonic.
    let pruned = backend
        .prune_comms_turn_deltas(&org_id, &room_id, &turn1_id)
        .await
        .unwrap();
    assert_eq!(pruned, 1);
    let next_ev = backend
        .append_comms_event(&dispatch_server::owner::backend::AppendCommsEventInput {
            org_id: org_id.clone(),
            room_id: room_id.clone(),
            turn_id: None,
            event_type: "room_paused".to_string(),
            payload_json: serde_json::json!({}),
        })
        .await
        .unwrap();
    assert!(next_ev.seq > last_detail_seq);

    // Atomic resumed_from_owner_input flag when owner posts to a needs_owner_input room.
    backend
        .pause_comms_room(
            &org_id,
            &room_id,
            dispatch_core::CommsRoomStatus::NeedsOwnerInput,
            "Need human approval",
            None,
        )
        .await
        .unwrap();
    let resume_res = backend
        .append_comms_message_and_enqueue_turns(
            &dispatch_server::owner::backend::AppendCommsMessageInput {
                id: dispatch_core::RoomMessageId::new("rmsg_pg_002").unwrap(),
                org_id: org_id.clone(),
                room_id: room_id.clone(),
                sender_kind: dispatch_core::CommsMessageSenderKind::Owner,
                sender_agent_id: None,
                turn_id: None,
                content: "Approved, go ahead.".to_string(),
                mentioned_agent_ids: Vec::new(),
                model: None,
                tool_summary_json: None,
                resume_from_owner_input: true,
                expected_escalation_card_id: None,
                require_no_escalation_card: false,
                allow_non_active_for_close: false,
                delivery_events: Vec::new(),
            },
            &[],
        )
        .await
        .unwrap();
    assert!(resume_res.resumed_from_owner_input);
    assert_eq!(
        resume_res.room.status,
        dispatch_core::CommsRoomStatus::Active
    );

    // Close cancels remaining queued turn.
    let close_res = backend
        .close_comms_room(&org_id, &room_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        close_res.room.status,
        dispatch_core::CommsRoomStatus::Closed
    );
    assert_eq!(close_res.cancelled_queued_turns, 1);
    assert!(close_res.transitioned_to_closed);

    db.cleanup().await;
}

#[tokio::test]
async fn postgres_owner_backend_active_turn_context_queries_match_presence_semantics() {
    use dispatch_core::{
        ChatMessageId, ChatScopeKind, ChatSessionId, ChatSessionStatus, ChatTurnId, ChatTurnMode,
        ChatTurnStatus, CommsMessageSenderKind, CommsRoomKind, CommsRoomStatus, CommsTurnStatus,
        RoomId, RoomMessageId, RoomTurnId,
    };
    use dispatch_server::owner::OwnerBackend as _;
    use dispatch_server::owner::backend::{
        AppendCommsMessageInput, ChatSessionMutation, CommsParticipantRecord, CommsRoomRecord,
        CompleteChatTurnInput, CompleteCommsTurnInput, EnqueueChatTurnInput, EnqueueCommsTurnInput,
        NewChatSessionInput, NewCommsRoomInput,
    };

    let Some(db) = TestDb::setup().await else {
        return;
    };
    let repos = db.repos();
    let backend = dispatch_server::owner::PostgresOwnerBackend::new(repos.clone());
    let now = Utc::now();

    let org_a = OrgId::new("org_pg_presence_a").unwrap();
    let org_b = OrgId::new("org_pg_presence_b").unwrap();
    let team_a = TeamId::new("team_pg_pres_a").unwrap();
    let team_b = TeamId::new("team_pg_pres_b").unwrap();
    let agent_a = AgentId::new("agent_pg_pres_a").unwrap();
    let agent_b = AgentId::new("agent_pg_pres_b").unwrap();
    let product_a = ProductId::new("prod_pg_pres_a").unwrap();
    let project_a = ProjectId::new("proj_pg_pres_a").unwrap();
    let ticket_a = TicketId::new("tkt_pg_pres_a").unwrap();

    repos
        .roster()
        .create_organization(&Organization::new(org_a.clone(), "Pres A", "pres-a").unwrap())
        .await
        .unwrap();
    repos
        .roster()
        .create_organization(&Organization::new(org_b.clone(), "Pres B", "pres-b").unwrap())
        .await
        .unwrap();
    repos
        .roster()
        .create_team(&Team::new(team_a.clone(), org_a.clone(), "Alpha", "ALP").unwrap())
        .await
        .unwrap();
    repos
        .roster()
        .create_team(&Team::new(team_b.clone(), org_b.clone(), "Beta", "BET").unwrap())
        .await
        .unwrap();
    repos
        .roster()
        .create_agent(
            &Agent::new(
                agent_a.clone(),
                org_a.clone(),
                team_a,
                "Agent A",
                "engineer",
                RuntimeKind::Codex,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    repos
        .roster()
        .create_agent(
            &Agent::new(
                agent_b.clone(),
                org_b.clone(),
                team_b,
                "Agent B",
                "engineer",
                RuntimeKind::Codex,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    repos
        .policy()
        .create_product_with_policy(
            &sample_product(&org_a, &product_a),
            &sample_product_policy(&org_a, &product_a),
            &[],
        )
        .await
        .unwrap();
    repos
        .work()
        .create_project(&ProjectRecord {
            id: project_a.clone(),
            org_id: org_a.clone(),
            product_id: product_a.clone(),
            title: "Presence Project".into(),
            description: "Presence parity".into(),
            status: ProjectStatus::Active,
            usage: ProjectUsage::default(),
            created_at: now,
            updated_at: now,
        })
        .await
        .unwrap();
    repos
        .work()
        .create_ticket(&TicketRecord {
            id: ticket_a.clone(),
            org_id: org_a.clone(),
            product_id: product_a.clone(),
            project_id: project_a.clone(),
            parent_ticket_id: None,
            assigned_agent_id: None,
            linear_issue_id: None,
            title: "Presence Ticket".into(),
            description: String::new(),
            workflow: TicketWorkflow::new(TicketStage::Ready).unwrap(),
            created_at: now,
            updated_at: now,
        })
        .await
        .unwrap();

    // --- Chat sessions & turns ---
    let chat_s1 = ChatSessionId::new("chat_pg_pres_1").unwrap();
    let chat_s2 = ChatSessionId::new("chat_pg_pres_2").unwrap();
    let chat_b = ChatSessionId::new("chat_pg_pres_b").unwrap();

    backend
        .create_chat_session(&NewChatSessionInput {
            id: chat_s1.clone(),
            org_id: org_a.clone(),
            agent_id: agent_a.clone(),
            scope_kind: ChatScopeKind::Ticket,
            product_id: Some(product_a.clone()),
            project_id: Some(project_a.clone()),
            ticket_id: Some(ticket_a.clone()),
            title: "Scoped Active Chat".into(),
            pinned: false,
            repository: None,
            base_ref: None,
            autonomy_override: None,
        })
        .await
        .unwrap();
    backend
        .create_chat_session(&NewChatSessionInput {
            id: chat_s2.clone(),
            org_id: org_a.clone(),
            agent_id: agent_a.clone(),
            scope_kind: ChatScopeKind::Workspace,
            product_id: None,
            project_id: None,
            ticket_id: None,
            title: "Archived Chat".into(),
            pinned: false,
            repository: None,
            base_ref: None,
            autonomy_override: None,
        })
        .await
        .unwrap();
    backend
        .create_chat_session(&NewChatSessionInput {
            id: chat_b.clone(),
            org_id: org_b.clone(),
            agent_id: agent_b.clone(),
            scope_kind: ChatScopeKind::Workspace,
            product_id: None,
            project_id: None,
            ticket_id: None,
            title: "Other Org Chat".into(),
            pinned: false,
            repository: None,
            base_ref: None,
            autonomy_override: None,
        })
        .await
        .unwrap();

    // s1: turn1 completed, turn2 running, turn3 queued (ordered by session_id ASC, turn_seq ASC).
    let ct_done = ChatTurnId::new("cturn_pg_done").unwrap();
    let ct_run = ChatTurnId::new("cturn_pg_run").unwrap();
    let ct_queued = ChatTurnId::new("cturn_pg_queued").unwrap();
    for (tid, mid, text) in [
        (&ct_done, "cmsg_pg_done", "first"),
        (&ct_run, "cmsg_pg_run", "second"),
        (&ct_queued, "cmsg_pg_queued", "third"),
    ] {
        backend
            .enqueue_chat_turn(&EnqueueChatTurnInput {
                turn_id: tid.clone(),
                owner_message_id: ChatMessageId::new(mid).unwrap(),
                org_id: org_a.clone(),
                session_id: chat_s1.clone(),
                mode: ChatTurnMode::Send,
                initial_status: ChatTurnStatus::Queued,
                content: text.into(),
            })
            .await
            .unwrap();
    }
    assert_eq!(
        backend
            .claim_next_queued_chat_turn(&org_a, &chat_s1)
            .await
            .unwrap()
            .claimed
            .unwrap()
            .id,
        ct_done
    );
    backend
        .complete_chat_turn(&CompleteChatTurnInput {
            org_id: org_a.clone(),
            session_id: chat_s1.clone(),
            turn_id: ct_done.clone(),
            status: ChatTurnStatus::Completed,
            agent_message: None,
            checkpoint_ref: None,
            error_summary: None,
            mark_needs_attention: false,
        })
        .await
        .unwrap();
    assert_eq!(
        backend
            .claim_next_queued_chat_turn(&org_a, &chat_s1)
            .await
            .unwrap()
            .claimed
            .unwrap()
            .id,
        ct_run
    );

    // s2: one running turn + one queued turn, then archive s2 -> running stays, queued excluded.
    let ct_arch_run = ChatTurnId::new("cturn_pg_arch_run").unwrap();
    let ct_arch_queued = ChatTurnId::new("cturn_pg_arch_queued").unwrap();
    backend
        .enqueue_chat_turn(&EnqueueChatTurnInput {
            turn_id: ct_arch_run.clone(),
            owner_message_id: ChatMessageId::new("cmsg_pg_arch_1").unwrap(),
            org_id: org_a.clone(),
            session_id: chat_s2.clone(),
            mode: ChatTurnMode::Send,
            initial_status: ChatTurnStatus::Queued,
            content: "in-flight".into(),
        })
        .await
        .unwrap();
    backend
        .enqueue_chat_turn(&EnqueueChatTurnInput {
            turn_id: ct_arch_queued.clone(),
            owner_message_id: ChatMessageId::new("cmsg_pg_arch_2").unwrap(),
            org_id: org_a.clone(),
            session_id: chat_s2.clone(),
            mode: ChatTurnMode::Send,
            initial_status: ChatTurnStatus::Queued,
            content: "queued-behind".into(),
        })
        .await
        .unwrap();
    assert_eq!(
        backend
            .claim_next_queued_chat_turn(&org_a, &chat_s2)
            .await
            .unwrap()
            .claimed
            .unwrap()
            .id,
        ct_arch_run
    );
    backend
        .mutate_chat_session(
            &org_a,
            &chat_s2,
            &ChatSessionMutation {
                status: Some(ChatSessionStatus::Archived),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // org_b: one queued turn to assert strict org isolation.
    let ct_org_b = ChatTurnId::new("cturn_pg_org_b").unwrap();
    backend
        .enqueue_chat_turn(&EnqueueChatTurnInput {
            turn_id: ct_org_b.clone(),
            owner_message_id: ChatMessageId::new("cmsg_pg_org_b").unwrap(),
            org_id: org_b.clone(),
            session_id: chat_b.clone(),
            mode: ChatTurnMode::Send,
            initial_status: ChatTurnStatus::Queued,
            content: "org b turn".into(),
        })
        .await
        .unwrap();

    let chat_ctx_a = backend
        .list_active_chat_turns_with_context_for_org(&org_a)
        .await
        .unwrap();
    let chat_ids_a: Vec<&str> = chat_ctx_a.iter().map(|c| c.turn.id.as_str()).collect();
    assert_eq!(
        chat_ids_a,
        vec![ct_run.as_str(), ct_queued.as_str(), ct_arch_run.as_str()]
    );
    assert_eq!(chat_ctx_a[0].agent_id, agent_a);
    assert_eq!(chat_ctx_a[0].session_title, "Scoped Active Chat");
    assert_eq!(chat_ctx_a[0].project_id.as_ref(), Some(&project_a));
    assert_eq!(chat_ctx_a[0].ticket_id.as_ref(), Some(&ticket_a));
    assert_eq!(chat_ctx_a[2].session_title, "Archived Chat");
    assert!(chat_ctx_a[2].project_id.is_none());

    let chat_ctx_b = backend
        .list_active_chat_turns_with_context_for_org(&org_b)
        .await
        .unwrap();
    assert_eq!(chat_ctx_b.len(), 1);
    assert_eq!(chat_ctx_b[0].turn.id, ct_org_b);

    // --- Comms rooms & turns ---
    let room_active = RoomId::new("room_pg_pres_active").unwrap();
    let room_paused = RoomId::new("room_pg_pres_paused").unwrap();
    let room_b = RoomId::new("room_pg_pres_b").unwrap();

    for (rid, oid, aid, title, prod, proj, tkt) in [
        (
            &room_active,
            &org_a,
            &agent_a,
            "Scoped Active Room",
            Some(product_a.clone()),
            Some(project_a.clone()),
            Some(ticket_a.clone()),
        ),
        (
            &room_paused,
            &org_a,
            &agent_a,
            "Paused Room",
            None,
            None,
            None,
        ),
        (
            &room_b,
            &org_b,
            &agent_b,
            "Other Org Room",
            None,
            None,
            None,
        ),
    ] {
        backend
            .create_comms_room(&NewCommsRoomInput {
                room: CommsRoomRecord {
                    id: rid.clone(),
                    org_id: oid.clone(),
                    title: title.into(),
                    topic: "Presence parity".into(),
                    kind: CommsRoomKind::IntraTeam,
                    status: CommsRoomStatus::Active,
                    pause_reason: None,
                    created_by_agent_id: None,
                    created_by_owner: true,
                    parent_chat_session_id: None,
                    product_id: prod,
                    project_id: proj,
                    ticket_id: tkt,
                    turn_count: 0,
                    turn_limit: 20,
                    escalation_card_id: None,
                    created_at: now,
                    updated_at: now,
                    closed_at: None,
                },
                participants: vec![CommsParticipantRecord {
                    room_id: rid.clone(),
                    agent_id: aid.clone(),
                    org_id: oid.clone(),
                    invited_by_agent_id: None,
                    invited_by_owner: true,
                    joined_at: now,
                }],
            })
            .await
            .unwrap();
    }

    let msg_a1 = RoomMessageId::new("rmsg_pg_pres_a1").unwrap();
    let msg_a2 = RoomMessageId::new("rmsg_pg_pres_a2").unwrap();
    let msg_b1 = RoomMessageId::new("rmsg_pg_pres_b1").unwrap();
    for (mid, oid, rid, aid) in [
        (&msg_a1, &org_a, &room_active, &agent_a),
        (&msg_a2, &org_a, &room_paused, &agent_a),
        (&msg_b1, &org_b, &room_b, &agent_b),
    ] {
        backend
            .append_comms_message(&AppendCommsMessageInput {
                id: mid.clone(),
                org_id: oid.clone(),
                room_id: rid.clone(),
                sender_kind: CommsMessageSenderKind::Owner,
                sender_agent_id: None,
                turn_id: None,
                content: "check".into(),
                mentioned_agent_ids: vec![aid.clone()],
                model: None,
                tool_summary_json: None,
                resume_from_owner_input: false,
                expected_escalation_card_id: None,
                require_no_escalation_card: false,
                allow_non_active_for_close: false,
                delivery_events: Vec::new(),
            })
            .await
            .unwrap();
    }

    // Active room: completed + running + queued.
    let rt_done = RoomTurnId::new("rturn_pg_01_done").unwrap();
    let rt_run = RoomTurnId::new("rturn_pg_02_run").unwrap();
    let rt_queued = RoomTurnId::new("rturn_pg_03_queued").unwrap();
    backend
        .enqueue_comms_turns(&[
            EnqueueCommsTurnInput {
                id: rt_done.clone(),
                org_id: org_a.clone(),
                room_id: room_active.clone(),
                target_agent_id: agent_a.clone(),
                triggered_by_message_id: msg_a1.clone(),
            },
            EnqueueCommsTurnInput {
                id: rt_run.clone(),
                org_id: org_a.clone(),
                room_id: room_active.clone(),
                target_agent_id: agent_a.clone(),
                triggered_by_message_id: msg_a1.clone(),
            },
            EnqueueCommsTurnInput {
                id: rt_queued.clone(),
                org_id: org_a.clone(),
                room_id: room_active.clone(),
                target_agent_id: agent_a.clone(),
                triggered_by_message_id: msg_a1,
            },
        ])
        .await
        .unwrap();
    assert!(matches!(
        backend
            .claim_next_queued_comms_turn(&org_a, &room_active)
            .await
            .unwrap(),
        dispatch_server::owner::backend::ClaimNextCommsTurnResult::Claimed { .. }
    ));
    backend
        .complete_comms_turn(&CompleteCommsTurnInput {
            org_id: org_a.clone(),
            room_id: room_active.clone(),
            turn_id: rt_done.clone(),
            status: CommsTurnStatus::Completed,
            error_message: None,
        })
        .await
        .unwrap();
    assert!(matches!(
        backend
            .claim_next_queued_comms_turn(&org_a, &room_active)
            .await
            .unwrap(),
        dispatch_server::owner::backend::ClaimNextCommsTurnResult::Claimed { .. }
    ));

    // Paused room: one running + one queued, then pause -> running stays, queued excluded.
    let rt_paused_run = RoomTurnId::new("rturn_pg_04_paused_run").unwrap();
    let rt_paused_queued = RoomTurnId::new("rturn_pg_05_paused_queued").unwrap();
    backend
        .enqueue_comms_turns(&[
            EnqueueCommsTurnInput {
                id: rt_paused_run.clone(),
                org_id: org_a.clone(),
                room_id: room_paused.clone(),
                target_agent_id: agent_a.clone(),
                triggered_by_message_id: msg_a2.clone(),
            },
            EnqueueCommsTurnInput {
                id: rt_paused_queued.clone(),
                org_id: org_a.clone(),
                room_id: room_paused.clone(),
                target_agent_id: agent_a.clone(),
                triggered_by_message_id: msg_a2,
            },
        ])
        .await
        .unwrap();
    assert!(matches!(
        backend
            .claim_next_queued_comms_turn(&org_a, &room_paused)
            .await
            .unwrap(),
        dispatch_server::owner::backend::ClaimNextCommsTurnResult::Claimed { .. }
    ));
    backend
        .pause_comms_room(
            &org_a,
            &room_paused,
            CommsRoomStatus::Paused,
            "Paused by owner",
            None,
        )
        .await
        .unwrap();

    // org_b room: one queued turn for org isolation.
    let rt_org_b = RoomTurnId::new("rturn_pg_06_org_b").unwrap();
    backend
        .enqueue_comms_turns(&[EnqueueCommsTurnInput {
            id: rt_org_b.clone(),
            org_id: org_b.clone(),
            room_id: room_b.clone(),
            target_agent_id: agent_b.clone(),
            triggered_by_message_id: msg_b1,
        }])
        .await
        .unwrap();

    let comms_ctx_a = backend
        .list_active_comms_turns_with_context_for_org(&org_a)
        .await
        .unwrap();
    let comms_ids_a: Vec<&str> = comms_ctx_a.iter().map(|c| c.turn.id.as_str()).collect();
    assert_eq!(
        comms_ids_a,
        vec![rt_run.as_str(), rt_queued.as_str(), rt_paused_run.as_str()]
    );
    assert_eq!(comms_ctx_a[0].room_title, "Scoped Active Room");
    assert_eq!(comms_ctx_a[0].project_id.as_ref(), Some(&project_a));
    assert_eq!(comms_ctx_a[0].ticket_id.as_ref(), Some(&ticket_a));
    assert_eq!(comms_ctx_a[2].room_title, "Paused Room");
    assert!(comms_ctx_a[2].project_id.is_none());

    let comms_ctx_b = backend
        .list_active_comms_turns_with_context_for_org(&org_b)
        .await
        .unwrap();
    assert_eq!(comms_ctx_b.len(), 1);
    assert_eq!(comms_ctx_b[0].turn.id, rt_org_b);

    db.cleanup().await;
}

#[tokio::test]
async fn postgres_pending_comms_approval_counts_and_room_summary_parity() {
    use dispatch_core::{
        CommsMessageSenderKind, CommsRoomKind, CommsRoomStatus, CommsTurnStatus, RoomId,
        RoomMessageId, RoomTurnId,
    };
    use dispatch_server::owner::OwnerBackend as _;
    use dispatch_server::owner::backend::{
        AppendCommsEventInput, AppendCommsMessageInput, CommsParticipantRecord, CommsRoomRecord,
        CompleteCommsTurnInput, EnqueueCommsTurnInput, NewCommsRoomInput,
    };
    use dispatch_server::owner::comms_engine::CommsRuntimeEngine;

    let Some(db) = TestDb::setup().await else {
        return;
    };
    let repos = db.repos();
    let backend = dispatch_server::owner::PostgresOwnerBackend::new(repos.clone());
    let now = Utc::now();

    let org_a = OrgId::new("org_pg_appr_a").unwrap();
    let org_b = OrgId::new("org_pg_appr_b").unwrap();
    let team_a = TeamId::new("team_pg_appr_a").unwrap();
    let team_b = TeamId::new("team_pg_appr_b").unwrap();
    let agent_a = AgentId::new("agent_pg_appr_a").unwrap();
    let agent_b = AgentId::new("agent_pg_appr_b").unwrap();

    for (org, slug, team, key, agent) in [
        (&org_a, "appr-a", &team_a, "APA", &agent_a),
        (&org_b, "appr-b", &team_b, "APB", &agent_b),
    ] {
        repos
            .roster()
            .create_organization(&Organization::new(org.clone(), org.as_str(), slug).unwrap())
            .await
            .unwrap();
        repos
            .roster()
            .create_team(&Team::new(team.clone(), org.clone(), team.as_str(), key).unwrap())
            .await
            .unwrap();
        repos
            .roster()
            .create_agent(
                &Agent::new(
                    agent.clone(),
                    org.clone(),
                    team.clone(),
                    agent.as_str(),
                    "Engineer",
                    RuntimeKind::Codex,
                )
                .unwrap(),
            )
            .await
            .unwrap();
    }

    let room_active = RoomId::new("room_pg_appr_active").unwrap();
    let room_closed = RoomId::new("room_pg_appr_closed").unwrap();
    let room_other_org = RoomId::new("room_pg_appr_org_b").unwrap();

    for (org, room_id, agent, title) in [
        (&org_a, &room_active, &agent_a, "Active Approvals Room"),
        (&org_a, &room_closed, &agent_a, "Closed Approvals Room"),
        (&org_b, &room_other_org, &agent_b, "Other Org Room"),
    ] {
        backend
            .create_comms_room(&NewCommsRoomInput {
                room: CommsRoomRecord {
                    id: room_id.clone(),
                    org_id: org.clone(),
                    title: title.to_string(),
                    topic: "Approval parity".to_string(),
                    kind: CommsRoomKind::IntraTeam,
                    status: CommsRoomStatus::Active,
                    pause_reason: None,
                    created_by_agent_id: None,
                    created_by_owner: true,
                    parent_chat_session_id: None,
                    product_id: None,
                    project_id: None,
                    ticket_id: None,
                    turn_count: 0,
                    turn_limit: 20,
                    escalation_card_id: None,
                    created_at: now,
                    updated_at: now,
                    closed_at: None,
                },
                participants: vec![CommsParticipantRecord {
                    room_id: room_id.clone(),
                    agent_id: agent.clone(),
                    org_id: org.clone(),
                    invited_by_agent_id: None,
                    invited_by_owner: true,
                    joined_at: now,
                }],
            })
            .await
            .unwrap();
    }

    let msg_a = RoomMessageId::new("rmsg_pg_appr_a1").unwrap();
    backend
        .append_comms_message(&AppendCommsMessageInput {
            id: msg_a.clone(),
            org_id: org_a.clone(),
            room_id: room_active.clone(),
            sender_kind: CommsMessageSenderKind::Owner,
            sender_agent_id: None,
            turn_id: None,
            content: "Run checks".to_string(),
            mentioned_agent_ids: vec![agent_a.clone()],
            model: None,
            tool_summary_json: None,
            resume_from_owner_input: false,
            expected_escalation_card_id: None,
            require_no_escalation_card: false,
            allow_non_active_for_close: false,
            delivery_events: Vec::new(),
        })
        .await
        .unwrap();

    let dead_turn = RoomTurnId::new("rturn_pg_appr_dead").unwrap();
    let live_turn = RoomTurnId::new("rturn_pg_appr_live").unwrap();
    backend
        .enqueue_comms_turns(&[
            EnqueueCommsTurnInput {
                id: dead_turn.clone(),
                org_id: org_a.clone(),
                room_id: room_active.clone(),
                target_agent_id: agent_a.clone(),
                triggered_by_message_id: msg_a.clone(),
            },
            EnqueueCommsTurnInput {
                id: live_turn.clone(),
                org_id: org_a.clone(),
                room_id: room_active.clone(),
                target_agent_id: agent_a.clone(),
                triggered_by_message_id: msg_a,
            },
        ])
        .await
        .unwrap();
    let _ = backend
        .claim_next_queued_comms_turn(&org_a, &room_active)
        .await
        .unwrap();
    backend
        .complete_comms_turn(&CompleteCommsTurnInput {
            org_id: org_a.clone(),
            room_id: room_active.clone(),
            turn_id: dead_turn.clone(),
            status: CommsTurnStatus::Failed,
            error_message: Some("terminated".to_string()),
        })
        .await
        .unwrap();
    let _ = backend
        .claim_next_queued_comms_turn(&org_a, &room_active)
        .await
        .unwrap();

    // Events in `room_active`:
    // - `card_dead` on failed turn -> excluded
    // - blank `decision_card_id` -> excluded
    // - `card_resolved` requested & resolved -> excluded
    // - `card_live_1` requested twice (distinct -> 1) + `card_live_2` -> total 2
    for (turn_id, event_type, payload_json) in [
        (
            Some(dead_turn.clone()),
            "approval_requested",
            serde_json::json!({ "decision_card_id": "card_pg_dead" }),
        ),
        (
            Some(live_turn.clone()),
            "approval_requested",
            serde_json::json!({ "decision_card_id": "   " }),
        ),
        (
            Some(live_turn.clone()),
            "approval_requested",
            serde_json::json!({ "decision_card_id": "card_pg_resolved" }),
        ),
        (
            Some(live_turn.clone()),
            "approval_resolved",
            serde_json::json!({ "decision_card_id": "card_pg_resolved", "approved": true }),
        ),
        (
            Some(live_turn.clone()),
            "approval_requested",
            serde_json::json!({ "decision_card_id": "card_pg_live_1" }),
        ),
        (
            Some(live_turn.clone()),
            "approval_requested",
            serde_json::json!({ "decision_card_id": "card_pg_live_1" }),
        ),
        (
            Some(live_turn.clone()),
            "approval_requested",
            serde_json::json!({ "decision_card_id": "card_pg_live_2" }),
        ),
    ] {
        backend
            .append_comms_event(&AppendCommsEventInput {
                org_id: org_a.clone(),
                room_id: room_active.clone(),
                turn_id,
                event_type: event_type.to_string(),
                payload_json,
            })
            .await
            .unwrap();
    }

    // Unresolved event in closed room -> must be excluded once closed.
    backend
        .append_comms_event(&AppendCommsEventInput {
            org_id: org_a.clone(),
            room_id: room_closed.clone(),
            turn_id: None,
            event_type: "approval_requested".to_string(),
            payload_json: serde_json::json!({ "decision_card_id": "card_pg_closed" }),
        })
        .await
        .unwrap();
    let _ = backend
        .close_comms_room(&org_a, &room_closed)
        .await
        .unwrap();

    // Unresolved event in `org_b` -> must NOT leak into `org_a`.
    backend
        .append_comms_event(&AppendCommsEventInput {
            org_id: org_b.clone(),
            room_id: room_other_org.clone(),
            turn_id: None,
            event_type: "approval_requested".to_string(),
            payload_json: serde_json::json!({ "decision_card_id": "card_pg_org_b" }),
        })
        .await
        .unwrap();

    let org_a_counts = backend
        .list_pending_comms_approval_counts_for_org(&org_a)
        .await
        .unwrap();
    assert_eq!(org_a_counts.len(), 1);
    assert_eq!(org_a_counts.get(&room_active).copied(), Some(2));
    assert_eq!(org_a_counts.get(&room_closed).copied(), None);
    assert_eq!(
        backend
            .count_pending_comms_approvals_for_room(&org_a, &room_active)
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        backend
            .count_pending_comms_approvals_for_room(&org_a, &room_closed)
            .await
            .unwrap(),
        0
    );

    let org_b_counts = backend
        .list_pending_comms_approval_counts_for_org(&org_b)
        .await
        .unwrap();
    assert_eq!(org_b_counts.len(), 1);
    assert_eq!(org_b_counts.get(&room_other_org).copied(), Some(1));

    // Verify `CommsRuntimeEngine::build_room_summaries` projects exact counts on `CommsRoomSummary`.
    let rooms_a = backend
        .list_comms_rooms_for_org(&org_a, None, 20)
        .await
        .unwrap();
    let summaries = CommsRuntimeEngine::new()
        .build_room_summaries(&backend, &org_a, &rooms_a)
        .await
        .unwrap();
    let active_summary = summaries
        .iter()
        .find(|r| r.id == room_active)
        .expect("active summary");
    let closed_summary = summaries
        .iter()
        .find(|r| r.id == room_closed)
        .expect("closed summary");
    assert_eq!(active_summary.pending_approval_count, 2);
    assert_eq!(closed_summary.pending_approval_count, 0);

    db.cleanup().await;
}
