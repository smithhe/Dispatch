//! Deterministic baseline workspace seeding for `dispatch-e2e-server`.
//!
//! Seeds `org_default`, default products, teams, agents (Codex, Antigravity, Cursor — intentionally
//! without per-agent CLI auth records so `HostService` resolves the scripted providers cleanly),
//! projects, tickets, and an initial inbox decision card.

use std::sync::Arc;

use chrono::Utc;
use dispatch_core::{
    ActionType, Agent, AgentId, ChatAutonomyMode, DecisionCard, DecisionCardId, DecisionCardKind,
    EnvironmentTier, ExecutionGuardrails, OrgId, Organization, PolicyScope, Product, ProductId,
    ProductPolicy, ProductStatus, ProjectGuardrails, ProjectId, ProjectScope, ProjectUsage,
    RepoIdentifier, RuntimeKind, TargetEnvironment, Team, TeamId, TicketId, TicketKind,
    TicketStage, TicketWorkflow,
};
use dispatch_server::db::{
    PendingQuestionRecord, PendingQuestionStatus, ProjectRecord, ProjectStatus, TicketRecord,
};
use dispatch_server::owner::backend::TeamMutation;
use dispatch_server::owner::{InMemoryOwnerBackend, OwnerBackend};
use dispatch_server::worker::InMemoryWorkerBackend;

pub const DEFAULT_ORG_ID: &str = "org_default";
pub const DEFAULT_PRODUCT_ID: &str = "prod_dispatch";
pub const DEFAULT_PROJECT_ID: &str = "proj_core";
pub const DEFAULT_TICKET_ID: &str = "tkt_ready_1";
pub const DEFAULT_AGENT_CODEX_ID: &str = "agent_codex";
pub const DEFAULT_AGENT_ANTIGRAVITY_ID: &str = "agent_antigravity";
pub const DEFAULT_AGENT_CURSOR_ID: &str = "agent_cursor";

/// Populates fresh in-memory owner and worker backends with deterministic baseline fixtures.
pub async fn seed_baseline_workspace(
    owner: &Arc<InMemoryOwnerBackend>,
    worker: &Arc<InMemoryWorkerBackend>,
) -> anyhow::Result<()> {
    let now = Utc::now();
    let org_id = OrgId::new(DEFAULT_ORG_ID)?;
    let org = Organization::new(org_id.clone(), "Dispatch E2E Org", "dispatch-e2e")?;
    owner.seed_organization(org.clone()).await?;
    worker.seed_organization(org).await?;

    let team_core_id = TeamId::new("team_core")?;
    let team_design_id = TeamId::new("team_design")?;
    let team_core = Team::new(
        team_core_id.clone(),
        org_id.clone(),
        "Core Engineering",
        "CORE",
    )?;
    let team_design = Team::new(team_design_id.clone(), org_id.clone(), "Design & QA", "DES")?;
    owner.seed_team(team_core.clone()).await?;
    owner.seed_team(team_design.clone()).await?;
    worker.seed_team(team_core).await?;
    worker.seed_team(team_design).await?;

    // Three first-class runtime agents — zero per-agent CLI auth records so HostService
    // delegates to `LegacyFallback` -> our registered ScriptedHarnessProvider instances.
    let agent_codex_id = AgentId::new(DEFAULT_AGENT_CODEX_ID)?;
    let agent_antigravity_id = AgentId::new(DEFAULT_AGENT_ANTIGRAVITY_ID)?;
    let agent_cursor_id = AgentId::new(DEFAULT_AGENT_CURSOR_ID)?;

    let agent_codex = Agent::new(
        agent_codex_id.clone(),
        org_id.clone(),
        team_core_id.clone(),
        "Codex Builder",
        "Staff Engineer",
        RuntimeKind::Codex,
    )?
    .with_chat_autonomy_mode(ChatAutonomyMode::ApprovalRequired);
    let agent_antigravity = Agent::new(
        agent_antigravity_id.clone(),
        org_id.clone(),
        team_core_id.clone(),
        "Antigravity Reviewer",
        "Principal Architect",
        RuntimeKind::Antigravity,
    )?
    .with_chat_autonomy_mode(ChatAutonomyMode::ApprovalRequired);
    let agent_cursor = Agent::new(
        agent_cursor_id.clone(),
        org_id.clone(),
        team_design_id.clone(),
        "Cursor Specialist",
        "Frontend Engineer",
        RuntimeKind::CursorCloud,
    )?
    .with_chat_autonomy_mode(ChatAutonomyMode::ApprovalRequired);

    for agent in [&agent_codex, &agent_antigravity, &agent_cursor] {
        owner.seed_agent(agent.clone()).await?;
        worker.seed_agent(agent.clone()).await?;
    }

    // Assign team leads after agents are registered in the org roster.
    owner
        .mutate_team(
            &org_id,
            &team_core_id,
            &TeamMutation {
                name: None,
                lead_agent_id: Some(Some(agent_codex_id.clone())),
            },
        )
        .await
        .map_err(|err| anyhow::anyhow!("failed to assign core team lead: {err}"))?;
    owner
        .mutate_team(
            &org_id,
            &team_design_id,
            &TeamMutation {
                name: None,
                lead_agent_id: Some(Some(agent_cursor_id.clone())),
            },
        )
        .await
        .map_err(|err| anyhow::anyhow!("failed to assign design team lead: {err}"))?;

    let prod_dispatch_id = ProductId::new(DEFAULT_PRODUCT_ID)?;
    let prod_mobile_id = ProductId::new("prod_mobile")?;
    owner
        .seed_product(Product::new(
            prod_dispatch_id.clone(),
            org_id.clone(),
            "Dispatch Platform",
            "dispatch-platform",
            "Core control plane and agent orchestration",
            ProductStatus::Active,
        )?)
        .await;
    owner
        .seed_product(Product::new(
            prod_mobile_id.clone(),
            org_id.clone(),
            "Dispatch Mobile",
            "dispatch-mobile",
            "Mobile and desktop companion client",
            ProductStatus::Active,
        )?)
        .await;

    let scope = PolicyScope::new(
        [
            RepoIdentifier::parse("acme/dispatch")?,
            RepoIdentifier::parse("acme/docs")?,
        ],
        [
            TargetEnvironment::new("dev-sandbox", EnvironmentTier::Development)?,
            TargetEnvironment::new("staging", EnvironmentTier::Staging)?,
        ],
        [
            ActionType::ReadRepo,
            ActionType::CreateBranch,
            ActionType::PushCode,
            ActionType::OpenPullRequest,
            ActionType::CommentPullRequest,
            ActionType::RunTests,
            ActionType::ManageTickets,
        ],
    )?;

    let policy_dispatch = ProductPolicy {
        org_id: org_id.clone(),
        product_id: prod_dispatch_id.clone(),
        scope: scope.clone(),
        execution_guardrails: ExecutionGuardrails::default(),
        project_guardrails: ProjectGuardrails::default(),
    };
    let policy_mobile = ProductPolicy {
        org_id: org_id.clone(),
        product_id: prod_mobile_id.clone(),
        scope: scope.clone(),
        execution_guardrails: ExecutionGuardrails::default(),
        project_guardrails: ProjectGuardrails::default(),
    };
    owner.seed_product_policy(policy_dispatch.clone()).await;
    owner.seed_product_policy(policy_mobile).await;
    worker.seed_product_policy(policy_dispatch.clone()).await;

    let proj_core_id = ProjectId::new(DEFAULT_PROJECT_ID)?;
    let proj_ui_id = ProjectId::new("proj_ui")?;
    let proj_core = ProjectRecord {
        id: proj_core_id.clone(),
        org_id: org_id.clone(),
        product_id: prod_dispatch_id.clone(),
        title: "Core Runtime".to_string(),
        description: "Deterministic streaming, approvals, and compaction".to_string(),
        status: ProjectStatus::Active,
        usage: ProjectUsage::default(),
        created_at: now,
        updated_at: now,
    };
    let proj_ui = ProjectRecord {
        id: proj_ui_id.clone(),
        org_id: org_id.clone(),
        product_id: prod_dispatch_id.clone(),
        title: "Web Workspace".to_string(),
        description: "Interactive board, chat, rooms, and inbox".to_string(),
        status: ProjectStatus::Active,
        usage: ProjectUsage::default(),
        created_at: now,
        updated_at: now,
    };
    owner.seed_project(proj_core.clone()).await;
    owner.seed_project(proj_ui).await;
    worker.seed_project(proj_core).await;

    let proj_core_scope = ProjectScope::derive(proj_core_id.clone(), &policy_dispatch, scope)?;
    owner.seed_project_scope(proj_core_scope.clone()).await;
    worker.seed_project_scope(proj_core_scope).await;
    worker
        .seed_project_guardrails(
            org_id.clone(),
            proj_core_id.clone(),
            ProjectGuardrails::default(),
        )
        .await;

    let ticket_ready_id = TicketId::new(DEFAULT_TICKET_ID)?;
    let ticket_progress_id = TicketId::new("tkt_progress_1")?;
    let ticket_review_id = TicketId::new("tkt_review_1")?;

    let ticket_ready = TicketRecord {
        id: ticket_ready_id.clone(),
        org_id: org_id.clone(),
        product_id: prod_dispatch_id.clone(),
        project_id: proj_core_id.clone(),
        parent_ticket_id: None,
        assigned_agent_id: Some(agent_codex_id.clone()),
        linear_issue_id: None,
        title: "Implement streaming retry indicator".to_string(),
        description: "Show reconnect status when SSE stream resumes after lag".to_string(),
        workflow: TicketWorkflow::new(TicketStage::Ready)?,
        created_at: now,
        updated_at: now,
    };
    let ticket_progress = TicketRecord {
        id: ticket_progress_id.clone(),
        org_id: org_id.clone(),
        product_id: prod_dispatch_id.clone(),
        project_id: proj_core_id.clone(),
        parent_ticket_id: None,
        assigned_agent_id: Some(agent_antigravity_id.clone()),
        linear_issue_id: None,
        title: "Audit comms approval badges".to_string(),
        description: "Verify pending room approval counters stay synchronized".to_string(),
        workflow: TicketWorkflow::new(TicketStage::InProgress)?,
        created_at: now,
        updated_at: now,
    };
    let ticket_review = TicketRecord {
        id: ticket_review_id.clone(),
        org_id: org_id.clone(),
        product_id: prod_dispatch_id.clone(),
        project_id: proj_ui_id.clone(),
        parent_ticket_id: None,
        assigned_agent_id: Some(agent_cursor_id.clone()),
        linear_issue_id: None,
        title: "Document runtime capability flags".to_string(),
        description: "Describe steer and native compaction support per harness".to_string(),
        workflow: TicketWorkflow::new_with_kind(TicketStage::InReview, TicketKind::NonCode)?,
        created_at: now,
        updated_at: now,
    };

    owner.seed_ticket(ticket_ready.clone()).await;
    owner.seed_ticket(ticket_progress.clone()).await;
    owner.seed_ticket(ticket_review).await;
    worker.seed_ticket(ticket_ready).await;
    worker.seed_ticket(ticket_progress).await;

    // Seed one baseline pending Decision Inbox card + linked pending ticket question.
    let card_id = DecisionCardId::new("card_seed_1")?;
    let card = DecisionCard::new(
        card_id.clone(),
        org_id.clone(),
        prod_dispatch_id.clone(),
        "Confirm retry backoff ceiling",
        DecisionCardKind::ClarificationQuestion {
            question: "Should SSE reconnect backoff cap at 15 seconds?".to_string(),
            options: vec!["Cap at 15s".to_string(), "Cap at 30s".to_string()],
        },
    )?
    .with_context(
        Some(proj_core_id.clone()),
        Some(ticket_progress_id.clone()),
        Some(agent_antigravity_id.clone()),
    )?;
    owner.seed_decision_card(card).await;
    owner
        .seed_pending_question(PendingQuestionRecord {
            id: "q_seed_1".to_string(),
            org_id,
            product_id: prod_dispatch_id,
            project_id: Some(proj_core_id),
            ticket_id: Some(ticket_progress_id),
            execution_id: None,
            decision_card_id: Some(card_id),
            asked_by: Some(agent_antigravity_id),
            question: "Should SSE reconnect backoff cap at 15 seconds?".to_string(),
            options: vec!["Cap at 15s".to_string(), "Cap at 30s".to_string()],
            status: PendingQuestionStatus::Pending,
            answer: None,
            answered_by: None,
            answered_at: None,
            created_at: now,
            updated_at: now,
        })
        .await;

    Ok(())
}
