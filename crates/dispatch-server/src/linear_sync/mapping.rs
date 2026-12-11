//! Per-team 6-stage Linear workflow mapping, automatic `Blocked` state provisioning,
//! and canonical `prior_stage`-preserving transition planning.

use std::collections::{HashMap, HashSet};

use dispatch_core::{OrgId, TeamId, TicketStage, TicketWorkflow, WorkflowError};
use serde::{Deserialize, Serialize};

use crate::db::LinearTeamStatusMapping;

use super::graphql::{CreateWorkflowStateInput, LinearGraphqlClient, LinearWorkflowState};
use super::store::SyncStore;
use super::{LinearBidirectionalError, LinearSyncConfig};

/// Optional explicit stage-to-Linear-state-ID overrides supplied during team enrollment.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TeamMappingOverrides {
    pub stage_to_linear_state_id: HashMap<TicketStage, String>,
}

/// Summary returned after provisioning and persisting a Linear team's 6-stage workflow mapping.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TeamMappingSummary {
    pub org_id: OrgId,
    pub team_id: TeamId,
    pub linear_team_id: String,
    pub created_blocked_state: bool,
    pub mappings: Vec<LinearTeamStatusMapping>,
}

/// Blocker metadata supplied when transitioning a ticket into [`TicketStage::Blocked`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockerContext {
    pub reason: String,
    pub owner: String,
    pub next_action: String,
}

impl BlockerContext {
    pub fn new(
        reason: impl Into<String>,
        owner: impl Into<String>,
        next_action: impl Into<String>,
    ) -> Self {
        Self {
            reason: reason.into(),
            owner: owner.into(),
            next_action: next_action.into(),
        }
    }

    /// Default metadata applied when a human externally moves an issue into `Blocked` in Linear.
    pub fn external_linear_default() -> Self {
        Self {
            reason: "Marked blocked in Linear".to_string(),
            owner: "linear".to_string(),
            next_action: "Resolve blocker in Linear or Dispatch".to_string(),
        }
    }
}

/// Queries a Linear team's workflow states, validates overrides and the other 5 canonical stages
/// BEFORE creating a remote `Blocked` state, provisions `Blocked` when missing, and resolves all
/// 6 canonical [`TicketStage`] mappings without persisting them yet.
pub(crate) async fn prepare_team_mappings<G>(
    org_id: &OrgId,
    team_id: &TeamId,
    linear_team_id: &str,
    graphql: &G,
    config: &LinearSyncConfig,
    overrides: Option<&TeamMappingOverrides>,
) -> Result<TeamMappingSummary, LinearBidirectionalError>
where
    G: LinearGraphqlClient + ?Sized,
{
    let mut states = graphql.list_team_workflow_states(linear_team_id).await?;

    let has_blocked_override = overrides
        .and_then(|o| o.stage_to_linear_state_id.get(&TicketStage::Blocked))
        .is_some();
    let has_blocked_state = states
        .iter()
        .any(|s| s.name.trim().eq_ignore_ascii_case("blocked"));

    let mut created_blocked_state = false;
    if !has_blocked_override && !has_blocked_state {
        // Pre-validate explicit overrides and the remaining 5 stages using a placeholder `Blocked`
        // state BEFORE calling `workflowStateCreate` so invalid overrides or incomplete teams
        // never create an orphaned remote `Blocked` state in Linear.
        let mut preview_states = states.clone();
        preview_states.push(LinearWorkflowState {
            id: "__dispatch_pending_blocked__".to_string(),
            name: "Blocked".to_string(),
            state_type: config.blocked_state_type.clone(),
            position: f64::INFINITY,
        });
        let _ = resolve_six_stage_mappings(
            org_id,
            team_id,
            linear_team_id,
            &preview_states,
            overrides,
        )?;

        let created = graphql
            .create_workflow_state(CreateWorkflowStateInput {
                team_id: linear_team_id.to_string(),
                name: "Blocked".to_string(),
                state_type: config.blocked_state_type.clone(),
                color: config.blocked_state_color.clone(),
                description: Some(
                    "Dedicated blocked state managed for bidirectional workflow sync.".to_string(),
                ),
            })
            .await?;
        states.push(created);
        created_blocked_state = true;
    }

    let mappings = resolve_six_stage_mappings(org_id, team_id, linear_team_id, &states, overrides)?;

    Ok(TeamMappingSummary {
        org_id: org_id.clone(),
        team_id: team_id.clone(),
        linear_team_id: linear_team_id.to_string(),
        created_blocked_state,
        mappings,
    })
}

/// Queries a Linear team's workflow states, provisions a dedicated `Blocked` state when missing,
/// maps all 6 canonical [`TicketStage`] values without duplicate state IDs, and persists the
/// result atomically via [`SyncStore::replace_team_mappings`].
pub async fn provision_team_mappings<G, S>(
    org_id: &OrgId,
    team_id: &TeamId,
    linear_team_id: &str,
    graphql: &G,
    store: &S,
    config: &LinearSyncConfig,
    overrides: Option<&TeamMappingOverrides>,
) -> Result<TeamMappingSummary, LinearBidirectionalError>
where
    G: LinearGraphqlClient + ?Sized,
    S: SyncStore + ?Sized,
{
    let summary =
        prepare_team_mappings(org_id, team_id, linear_team_id, graphql, config, overrides).await?;
    store
        .replace_team_mappings(org_id, team_id, &summary.mappings)
        .await?;
    Ok(summary)
}

/// Upserts a single stage mapping for an enrolled team via [`SyncStore::upsert_mapping`].
pub async fn upsert_stage_mapping<S>(
    store: &S,
    mapping: &LinearTeamStatusMapping,
) -> Result<(), LinearBidirectionalError>
where
    S: SyncStore + ?Sized,
{
    store.upsert_mapping(mapping).await?;
    Ok(())
}

/// Deterministically resolves all 6 canonical [`TicketStage`] values onto distinct Linear workflow
/// states for `linear_team_id`.
pub fn resolve_six_stage_mappings(
    org_id: &OrgId,
    team_id: &TeamId,
    linear_team_id: &str,
    states: &[LinearWorkflowState],
    overrides: Option<&TeamMappingOverrides>,
) -> Result<Vec<LinearTeamStatusMapping>, LinearBidirectionalError> {
    let mut sorted: Vec<&LinearWorkflowState> = states.iter().collect();
    sorted.sort_by(|a, b| {
        a.position
            .total_cmp(&b.position)
            .then_with(|| a.id.cmp(&b.id))
    });

    let mut assigned: HashMap<TicketStage, &LinearWorkflowState> = HashMap::with_capacity(6);
    let mut used_ids: HashSet<&str> = HashSet::with_capacity(6);

    // 1. Apply any explicit operator overrides first, validating existence and uniqueness.
    if let Some(overrides) = overrides {
        for &stage in &TicketStage::ALL {
            if let Some(wanted_id) = overrides.stage_to_linear_state_id.get(&stage) {
                let found = sorted
                    .iter()
                    .copied()
                    .find(|s| s.id == *wanted_id)
                    .ok_or_else(|| LinearBidirectionalError::InvalidMappingOverride {
                        stage,
                        reason: format!(
                            "Linear state `{wanted_id}` does not exist on team `{linear_team_id}`"
                        ),
                    })?;
                if !used_ids.insert(found.id.as_str()) {
                    return Err(LinearBidirectionalError::InvalidMappingOverride {
                        stage,
                        reason: format!(
                            "Linear state `{wanted_id}` is already assigned to another stage"
                        ),
                    });
                }
                assigned.insert(stage, found);
            }
        }
    }

    let mut pick = |stage: TicketStage,
                    predicate: &dyn Fn(&LinearWorkflowState) -> bool,
                    prefer_last: bool| {
        if assigned.contains_key(&stage) {
            return;
        }
        let chosen = if prefer_last {
            sorted
                .iter()
                .rev()
                .copied()
                .find(|s| !used_ids.contains(s.id.as_str()) && predicate(s))
        } else {
            sorted
                .iter()
                .copied()
                .find(|s| !used_ids.contains(s.id.as_str()) && predicate(s))
        };
        if let Some(state) = chosen {
            used_ids.insert(state.id.as_str());
            assigned.insert(stage, state);
        }
    };

    // 2. Blocked: dedicated case-insensitive "Blocked" state.
    pick(
        TicketStage::Blocked,
        &|s| s.name.trim().eq_ignore_ascii_case("blocked"),
        false,
    );

    // 3. Done: completed state named "Done", else first completed state.
    pick(
        TicketStage::Done,
        &|s| {
            s.state_type.eq_ignore_ascii_case("completed")
                && s.name.trim().eq_ignore_ascii_case("done")
        },
        false,
    );
    pick(
        TicketStage::Done,
        &|s| s.state_type.eq_ignore_ascii_case("completed"),
        false,
    );

    // 4. InReview (name match first so "In Review" is not consumed by generic "started" InProgress).
    pick(
        TicketStage::InReview,
        &|s| s.state_type.eq_ignore_ascii_case("started") && is_review_state_name(&s.name),
        false,
    );
    pick(
        TicketStage::InReview,
        &|s| {
            !s.state_type.eq_ignore_ascii_case("completed")
                && !s.state_type.eq_ignore_ascii_case("canceled")
                && is_review_state_name(&s.name)
        },
        false,
    );

    // 5. InProgress: started state named "In Progress" / "Doing" / "Active", else first started state.
    pick(
        TicketStage::InProgress,
        &|s| s.state_type.eq_ignore_ascii_case("started") && is_in_progress_state_name(&s.name),
        false,
    );
    pick(
        TicketStage::InProgress,
        &|s| s.state_type.eq_ignore_ascii_case("started"),
        false,
    );

    // 6. Fallback InReview: if a team has a second started state without "review" in its name,
    //    pick the later-positioned remaining started state.
    pick(
        TicketStage::InReview,
        &|s| s.state_type.eq_ignore_ascii_case("started"),
        true,
    );

    // 7. Ready: unstarted state named "Ready" / "Todo" / "To Do", else first unstarted state.
    pick(
        TicketStage::Ready,
        &|s| s.state_type.eq_ignore_ascii_case("unstarted") && is_ready_state_name(&s.name),
        false,
    );
    pick(
        TicketStage::Ready,
        &|s| s.state_type.eq_ignore_ascii_case("unstarted"),
        false,
    );

    // 8. Backlog: backlog state, else triage state, else remaining unstarted state.
    pick(
        TicketStage::Backlog,
        &|s| {
            s.state_type.eq_ignore_ascii_case("backlog")
                && s.name.trim().eq_ignore_ascii_case("backlog")
        },
        false,
    );
    pick(
        TicketStage::Backlog,
        &|s| s.state_type.eq_ignore_ascii_case("backlog"),
        false,
    );
    pick(
        TicketStage::Backlog,
        &|s| s.state_type.eq_ignore_ascii_case("triage"),
        false,
    );
    pick(
        TicketStage::Backlog,
        &|s| s.state_type.eq_ignore_ascii_case("unstarted"),
        false,
    );

    let missing_stages: Vec<TicketStage> = TicketStage::ALL
        .iter()
        .copied()
        .filter(|stage| !assigned.contains_key(stage))
        .collect();
    if !missing_stages.is_empty() {
        return Err(LinearBidirectionalError::IncompleteTeamStates {
            linear_team_id: linear_team_id.to_string(),
            missing_stages,
        });
    }

    let mappings = TicketStage::ALL
        .iter()
        .map(|&stage| {
            let state = assigned[&stage];
            LinearTeamStatusMapping {
                org_id: org_id.clone(),
                team_id: team_id.clone(),
                stage,
                linear_state_id: state.id.clone(),
                linear_state_name: state.name.clone(),
                linear_state_type: state.state_type.clone(),
            }
        })
        .collect();
    Ok(mappings)
}

/// Plans a sequence of validated [`TicketWorkflow`] updates to move from `current` to `target`,
/// preserving and restoring `prior_stage` on `Blocked` transitions and stepping through canonical
/// active-stage edges (`Backlog <-> Ready <-> InProgress <-> InReview`) when an external edit
/// jumps across non-adjacent stages.
pub fn plan_stage_transition_steps(
    current: &TicketWorkflow,
    target: TicketStage,
    blocker: Option<BlockerContext>,
) -> Result<Vec<TicketWorkflow>, LinearBidirectionalError> {
    if current.stage() == target {
        return Ok(Vec::new());
    }
    if current.stage() == TicketStage::Done {
        return Err(WorkflowError::InvalidTransition {
            from: TicketStage::Done,
            to: target,
        }
        .into());
    }

    let mut steps = Vec::new();
    let mut cursor = current.clone();

    if target == TicketStage::Blocked {
        let ctx = blocker.unwrap_or_else(BlockerContext::external_linear_default);
        cursor.block(ctx.reason, ctx.owner, ctx.next_action)?;
        steps.push(cursor);
        return Ok(steps);
    }

    if cursor.stage() == TicketStage::Blocked {
        let restored_stage = cursor.unblock()?;
        steps.push(cursor.clone());
        if restored_stage == target {
            return Ok(steps);
        }
    }

    if target == TicketStage::Done {
        // Never synthesize `Done` via `TicketWorkflow::restore`: completion must go through
        // `TicketWorkflow::complete_code_with_gate` or `TicketWorkflow::complete_non_code` so
        // review-gate, PR-merge, and verification invariants cannot be bypassed.
        return Err(WorkflowError::UseCompleteForDone.into());
    }

    // Step across canonical active stages: Backlog (0) <-> Ready (1) <-> InProgress (2) <-> InReview (3).
    const ACTIVE_ORDER: [TicketStage; 4] = [
        TicketStage::Backlog,
        TicketStage::Ready,
        TicketStage::InProgress,
        TicketStage::InReview,
    ];
    let from_idx = ACTIVE_ORDER
        .iter()
        .position(|&s| s == cursor.stage())
        .ok_or(WorkflowError::InvalidTransition {
            from: cursor.stage(),
            to: target,
        })?;
    let to_idx =
        ACTIVE_ORDER
            .iter()
            .position(|&s| s == target)
            .ok_or(WorkflowError::InvalidTransition {
                from: cursor.stage(),
                to: target,
            })?;

    if from_idx < to_idx {
        for next_stage in &ACTIVE_ORDER[(from_idx + 1)..=to_idx] {
            cursor.transition_to(*next_stage)?;
            steps.push(cursor.clone());
        }
    } else {
        for next_stage in ACTIVE_ORDER[to_idx..from_idx].iter().rev() {
            cursor.transition_to(*next_stage)?;
            steps.push(cursor.clone());
        }
    }

    Ok(steps)
}

fn is_review_state_name(name: &str) -> bool {
    let lower = name.trim().to_ascii_lowercase();
    lower.contains("review")
}

fn is_in_progress_state_name(name: &str) -> bool {
    let lower = name.trim().to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "in progress" | "in-progress" | "in_progress" | "doing" | "working" | "active"
    )
}

fn is_ready_state_name(name: &str) -> bool {
    let lower = name.trim().to_ascii_lowercase();
    matches!(lower.as_str(), "ready" | "todo" | "to do" | "queued")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::linear_sync::memory::{InMemoryLinearGraphqlClient, InMemorySyncStore};

    fn sample_states_without_blocked() -> Vec<LinearWorkflowState> {
        vec![
            LinearWorkflowState {
                id: "st-backlog".into(),
                name: "Backlog".into(),
                state_type: "backlog".into(),
                position: 0.0,
            },
            LinearWorkflowState {
                id: "st-todo".into(),
                name: "Todo".into(),
                state_type: "unstarted".into(),
                position: 1.0,
            },
            LinearWorkflowState {
                id: "st-ip".into(),
                name: "In Progress".into(),
                state_type: "started".into(),
                position: 2.0,
            },
            LinearWorkflowState {
                id: "st-review".into(),
                name: "In Review".into(),
                state_type: "started".into(),
                position: 3.0,
            },
            LinearWorkflowState {
                id: "st-done".into(),
                name: "Done".into(),
                state_type: "completed".into(),
                position: 4.0,
            },
        ]
    }

    #[tokio::test]
    async fn provisions_missing_blocked_state_and_reuses_existing_case_insensitive_blocked() {
        let graphql = InMemoryLinearGraphqlClient::new();
        let store = InMemorySyncStore::new();
        let org = OrgId::new("org_1").unwrap();
        let team = TeamId::new("team_1").unwrap();
        let config = LinearSyncConfig::default();

        // Team without Blocked: provisions one via workflowStateCreate.
        graphql.set_team_states("lin-team-1", sample_states_without_blocked());
        let summary =
            provision_team_mappings(&org, &team, "lin-team-1", &graphql, &store, &config, None)
                .await
                .expect("provision team");
        assert!(summary.created_blocked_state);
        assert_eq!(summary.mappings.len(), 6);
        assert_eq!(graphql.created_states().len(), 1);
        assert_eq!(graphql.created_states()[0].name, "Blocked");

        // Team already having lowercase "blocked": reuses it without calling workflowStateCreate.
        let mut with_existing = sample_states_without_blocked();
        with_existing.push(LinearWorkflowState {
            id: "st-existing-blocked".into(),
            name: "blocked".into(),
            state_type: "started".into(),
            position: 2.5,
        });
        graphql.set_team_states("lin-team-2", with_existing);
        let team2 = TeamId::new("team_2").unwrap();
        let summary2 =
            provision_team_mappings(&org, &team2, "lin-team-2", &graphql, &store, &config, None)
                .await
                .expect("provision team 2");
        assert!(!summary2.created_blocked_state);
        assert_eq!(graphql.created_states().len(), 1);
        let blocked = store
            .find_mapping_by_stage(&org, &team2, TicketStage::Blocked)
            .await
            .unwrap()
            .expect("blocked mapping");
        assert_eq!(blocked.linear_state_id, "st-existing-blocked");
    }

    #[test]
    fn transition_planner_preserves_and_restores_prior_stage_across_block_unblock() {
        let wf = TicketWorkflow::new(TicketStage::InReview).unwrap();
        let block_steps = plan_stage_transition_steps(
            &wf,
            TicketStage::Blocked,
            Some(BlockerContext::new(
                "Awaiting review",
                "owner",
                "Approve PR",
            )),
        )
        .unwrap();
        assert_eq!(block_steps.len(), 1);
        assert_eq!(block_steps[0].stage(), TicketStage::Blocked);
        assert_eq!(
            block_steps[0].blocker().unwrap().prior_stage,
            TicketStage::InReview
        );

        // Unblocking back to prior_stage takes 1 step.
        let restore_steps =
            plan_stage_transition_steps(&block_steps[0], TicketStage::InReview, None).unwrap();
        assert_eq!(restore_steps.len(), 1);
        assert_eq!(restore_steps[0].stage(), TicketStage::InReview);
        assert!(restore_steps[0].blocker().is_none());

        // Unblocking directly to Ready restores prior_stage (InReview) then steps InProgress -> Ready.
        let jump_steps =
            plan_stage_transition_steps(&block_steps[0], TicketStage::Ready, None).unwrap();
        let stages: Vec<TicketStage> = jump_steps.iter().map(TicketWorkflow::stage).collect();
        assert_eq!(
            stages,
            vec![
                TicketStage::InReview,
                TicketStage::InProgress,
                TicketStage::Ready
            ]
        );
    }
}
