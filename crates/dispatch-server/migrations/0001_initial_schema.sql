-- Dispatch core PostgreSQL schema.
-- All tables are created unqualified so isolated test schemas and custom search_path work cleanly.

CREATE TABLE organizations (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL CHECK (btrim(name) <> ''),
    slug TEXT NOT NULL UNIQUE CHECK (slug ~ '^[a-z0-9]+(-[a-z0-9]+)*$'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE teams (
    id TEXT PRIMARY KEY,
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    name TEXT NOT NULL CHECK (btrim(name) <> ''),
    team_key TEXT NOT NULL CHECK (btrim(team_key) <> ''),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (org_id, id)
);

CREATE UNIQUE INDEX idx_teams_org_lower_key ON teams (org_id, lower(team_key));

CREATE TABLE agents (
    id TEXT PRIMARY KEY,
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    team_id TEXT NOT NULL,
    name TEXT NOT NULL CHECK (btrim(name) <> ''),
    role TEXT NOT NULL CHECK (btrim(role) <> ''),
    runtime_kind TEXT NOT NULL CHECK (
        runtime_kind IN ('codex', 'hermes', 'cursor_cloud', 'antigravity')
    ),
    host_id TEXT,
    reports_to TEXT,
    credential_grants TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    execution_permissions TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'paused', 'disabled')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (org_id, id),
    FOREIGN KEY (org_id, team_id) REFERENCES teams (org_id, id) ON DELETE RESTRICT,
    FOREIGN KEY (org_id, reports_to) REFERENCES agents (org_id, id) ON DELETE RESTRICT,
    CHECK (reports_to IS NULL OR reports_to <> id),
    CHECK (host_id IS NULL OR btrim(host_id) <> ''),
    CHECK (runtime_kind <> 'hermes' OR (host_id IS NOT NULL AND btrim(host_id) <> ''))
);

CREATE INDEX idx_agents_org_team ON agents (org_id, team_id);
CREATE INDEX idx_agents_org_reports_to ON agents (org_id, reports_to) WHERE reports_to IS NOT NULL;

CREATE TABLE project_policies (
    project_id TEXT PRIMARY KEY,
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    allowed_repositories TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    allowed_actions TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    stall_timeout_secs BIGINT NOT NULL CHECK (stall_timeout_secs > 0),
    soft_checkpoint_secs BIGINT NOT NULL CHECK (soft_checkpoint_secs > stall_timeout_secs),
    hard_ceiling_secs BIGINT NOT NULL CHECK (hard_ceiling_secs >= soft_checkpoint_secs),
    max_active_secs BIGINT NOT NULL CHECK (max_active_secs > 0),
    max_attempts INTEGER NOT NULL CHECK (max_attempts > 0),
    max_review_rounds INTEGER NOT NULL CHECK (max_review_rounds > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (org_id, project_id)
);

CREATE TABLE project_policy_environments (
    project_id TEXT NOT NULL REFERENCES project_policies (project_id) ON DELETE CASCADE,
    environment_name TEXT NOT NULL CHECK (btrim(environment_name) <> ''),
    environment_tier TEXT NOT NULL CHECK (
        environment_tier IN ('development', 'staging', 'production')
    ),
    PRIMARY KEY (project_id, environment_name)
);

CREATE TABLE linear_team_status_mappings (
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    team_id TEXT NOT NULL,
    stage TEXT NOT NULL CHECK (
        stage IN ('backlog', 'ready', 'in_progress', 'blocked', 'in_review', 'done')
    ),
    linear_state_id TEXT NOT NULL CHECK (btrim(linear_state_id) <> ''),
    linear_state_name TEXT NOT NULL CHECK (btrim(linear_state_name) <> ''),
    linear_state_type TEXT NOT NULL CHECK (btrim(linear_state_type) <> ''),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (team_id, stage),
    UNIQUE (team_id, linear_state_id),
    FOREIGN KEY (org_id, team_id) REFERENCES teams (org_id, id) ON DELETE CASCADE
);

CREATE TABLE goals (
    id TEXT PRIMARY KEY,
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    project_id TEXT NOT NULL,
    title TEXT NOT NULL CHECK (btrim(title) <> ''),
    description TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'active' CHECK (
        status IN ('active', 'paused', 'completed', 'cancelled')
    ),
    active_secs BIGINT NOT NULL DEFAULT 0 CHECK (active_secs >= 0),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    review_rounds INTEGER NOT NULL DEFAULT 0 CHECK (review_rounds >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (org_id, id),
    UNIQUE (org_id, project_id, id),
    FOREIGN KEY (org_id, project_id) REFERENCES project_policies (org_id, project_id) ON DELETE RESTRICT
);

CREATE INDEX idx_goals_org_project ON goals (org_id, project_id);

CREATE TABLE goal_scopes (
    goal_id TEXT PRIMARY KEY,
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    project_id TEXT NOT NULL,
    allowed_repositories TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    allowed_actions TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (org_id, project_id, goal_id),
    FOREIGN KEY (org_id, project_id, goal_id) REFERENCES goals (org_id, project_id, id) ON DELETE CASCADE
);

CREATE TABLE goal_scope_environments (
    goal_id TEXT NOT NULL REFERENCES goal_scopes (goal_id) ON DELETE CASCADE,
    environment_name TEXT NOT NULL CHECK (btrim(environment_name) <> ''),
    environment_tier TEXT NOT NULL CHECK (
        environment_tier IN ('development', 'staging', 'production')
    ),
    PRIMARY KEY (goal_id, environment_name)
);

CREATE TABLE routines (
    id TEXT PRIMARY KEY CHECK (btrim(id) <> ''),
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    project_id TEXT NOT NULL,
    goal_id TEXT,
    assigned_agent_id TEXT,
    name TEXT NOT NULL CHECK (btrim(name) <> ''),
    schedule_cron TEXT NOT NULL CHECK (btrim(schedule_cron) <> ''),
    prompt_template TEXT NOT NULL CHECK (btrim(prompt_template) <> ''),
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    last_run_at TIMESTAMPTZ,
    next_run_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    FOREIGN KEY (org_id, project_id) REFERENCES project_policies (org_id, project_id) ON DELETE RESTRICT,
    FOREIGN KEY (org_id, project_id, goal_id) REFERENCES goals (org_id, project_id, id) ON DELETE SET NULL (goal_id),
    FOREIGN KEY (org_id, assigned_agent_id) REFERENCES agents (org_id, id) ON DELETE RESTRICT
);

CREATE INDEX idx_routines_org_enabled ON routines (org_id, enabled);

CREATE TABLE tickets (
    id TEXT PRIMARY KEY,
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    project_id TEXT NOT NULL,
    goal_id TEXT NOT NULL,
    parent_ticket_id TEXT,
    assigned_agent_id TEXT,
    linear_issue_id TEXT UNIQUE,
    title TEXT NOT NULL CHECK (btrim(title) <> ''),
    description TEXT NOT NULL DEFAULT '',
    kind TEXT NOT NULL DEFAULT 'code' CHECK (kind IN ('code', 'non_code')),
    stage TEXT NOT NULL DEFAULT 'backlog' CHECK (
        stage IN ('backlog', 'ready', 'in_progress', 'blocked', 'in_review', 'done')
    ),
    blocker_reason TEXT,
    blocker_owner TEXT,
    blocker_next_action TEXT,
    blocker_prior_stage TEXT CHECK (
        blocker_prior_stage IS NULL
        OR blocker_prior_stage IN ('backlog', 'ready', 'in_progress', 'in_review')
    ),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (org_id, id),
    UNIQUE (org_id, project_id, id),
    UNIQUE (org_id, goal_id, id),
    UNIQUE (org_id, project_id, goal_id, id),
    FOREIGN KEY (org_id, project_id, goal_id) REFERENCES goals (org_id, project_id, id) ON DELETE CASCADE,
    FOREIGN KEY (org_id, project_id, goal_id, parent_ticket_id)
        REFERENCES tickets (org_id, project_id, goal_id, id) ON DELETE RESTRICT,
    FOREIGN KEY (org_id, assigned_agent_id) REFERENCES agents (org_id, id) ON DELETE RESTRICT,
    CHECK (parent_ticket_id IS NULL OR parent_ticket_id <> id),
    CHECK (
        (
            stage = 'blocked'
            AND blocker_reason IS NOT NULL AND btrim(blocker_reason) <> ''
            AND blocker_owner IS NOT NULL AND btrim(blocker_owner) <> ''
            AND blocker_next_action IS NOT NULL AND btrim(blocker_next_action) <> ''
            AND blocker_prior_stage IS NOT NULL
        )
        OR (
            stage <> 'blocked'
            AND blocker_reason IS NULL
            AND blocker_owner IS NULL
            AND blocker_next_action IS NULL
            AND blocker_prior_stage IS NULL
        )
    )
);

CREATE INDEX idx_tickets_goal_parent ON tickets (goal_id, parent_ticket_id);
CREATE INDEX idx_tickets_org_stage ON tickets (org_id, stage);

CREATE TABLE subtask_scopes (
    ticket_id TEXT PRIMARY KEY,
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    project_id TEXT NOT NULL,
    goal_id TEXT NOT NULL,
    parent_ticket_id TEXT,
    ancestor_ticket_ids TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    allowed_repositories TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    allowed_actions TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (org_id, project_id, goal_id, ticket_id),
    FOREIGN KEY (org_id, project_id, goal_id, ticket_id)
        REFERENCES tickets (org_id, project_id, goal_id, id) ON DELETE CASCADE,
    FOREIGN KEY (org_id, project_id, goal_id)
        REFERENCES goal_scopes (org_id, project_id, goal_id) ON DELETE RESTRICT,
    FOREIGN KEY (org_id, project_id, goal_id, parent_ticket_id)
        REFERENCES subtask_scopes (org_id, project_id, goal_id, ticket_id) ON DELETE RESTRICT,
    CHECK (parent_ticket_id IS NULL OR parent_ticket_id <> ticket_id),
    CHECK (
        (parent_ticket_id IS NULL AND cardinality(ancestor_ticket_ids) = 0)
        OR (
            parent_ticket_id IS NOT NULL
            AND cardinality(ancestor_ticket_ids) >= 1
            AND array_lower(ancestor_ticket_ids, 1) = 1
            AND ancestor_ticket_ids[1] IS NOT NULL
            AND ancestor_ticket_ids[1] = parent_ticket_id
            AND array_position(ancestor_ticket_ids, NULL) IS NULL
        )
    )
);

CREATE INDEX idx_subtask_scopes_parent
    ON subtask_scopes (parent_ticket_id, ticket_id)
    WHERE parent_ticket_id IS NOT NULL;

CREATE TABLE subtask_scope_environments (
    ticket_id TEXT NOT NULL REFERENCES subtask_scopes (ticket_id) ON DELETE CASCADE,
    environment_name TEXT NOT NULL CHECK (btrim(environment_name) <> ''),
    environment_tier TEXT NOT NULL CHECK (
        environment_tier IN ('development', 'staging', 'production')
    ),
    PRIMARY KEY (ticket_id, environment_name)
);

CREATE TABLE execution_runs (
    id TEXT PRIMARY KEY,
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    goal_id TEXT NOT NULL,
    ticket_id TEXT NOT NULL,
    ancestor_ticket_ids TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    agent_id TEXT NOT NULL,
    host_id TEXT,
    outcome TEXT NOT NULL CHECK (
        outcome IN ('running', 'cancelling', 'completed', 'failed', 'cancelled', 'unknown_hold')
    ),
    stop_requested TEXT CHECK (stop_requested IS NULL OR stop_requested IN ('goal', 'ticket')),
    hold_reason TEXT,
    reconciliation_note TEXT,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMPTZ,
    UNIQUE (org_id, id),
    UNIQUE (org_id, goal_id, ticket_id, id),
    FOREIGN KEY (org_id, goal_id) REFERENCES goals (org_id, id) ON DELETE RESTRICT,
    FOREIGN KEY (org_id, goal_id, ticket_id) REFERENCES tickets (org_id, goal_id, id) ON DELETE RESTRICT,
    FOREIGN KEY (org_id, agent_id) REFERENCES agents (org_id, id) ON DELETE RESTRICT,
    CHECK (outcome <> 'running' OR stop_requested IS NULL),
    CHECK (outcome <> 'cancelling' OR stop_requested IS NOT NULL),
    CHECK (outcome <> 'unknown_hold' OR (hold_reason IS NOT NULL AND btrim(hold_reason) <> '')),
    CHECK (outcome NOT IN ('running', 'cancelling') OR hold_reason IS NULL),
    CHECK (outcome IN ('completed', 'failed', 'cancelled') OR reconciliation_note IS NULL),
    CHECK (
        outcome NOT IN ('completed', 'failed', 'cancelled')
        OR ((hold_reason IS NULL) = (reconciliation_note IS NULL))
    ),
    CHECK ((outcome IN ('completed', 'failed', 'cancelled')) = (finished_at IS NOT NULL)),
    CHECK (hold_reason IS NULL OR btrim(hold_reason) <> ''),
    CHECK (reconciliation_note IS NULL OR btrim(reconciliation_note) <> ''),
    CHECK (host_id IS NULL OR btrim(host_id) <> '')
);

-- Single active/held execution per agent, per ticket, and per shared host.
CREATE UNIQUE INDEX idx_execution_runs_active_agent
    ON execution_runs (agent_id)
    WHERE outcome IN ('running', 'cancelling', 'unknown_hold');

CREATE UNIQUE INDEX idx_execution_runs_active_ticket
    ON execution_runs (ticket_id)
    WHERE outcome IN ('running', 'cancelling', 'unknown_hold');

CREATE UNIQUE INDEX idx_execution_runs_active_host
    ON execution_runs (host_id)
    WHERE host_id IS NOT NULL AND outcome IN ('running', 'cancelling', 'unknown_hold');

CREATE INDEX idx_execution_runs_ticket_started ON execution_runs (ticket_id, started_at DESC);
CREATE INDEX idx_execution_runs_goal_outcome ON execution_runs (goal_id, outcome);

CREATE TABLE stop_controls (
    id BIGSERIAL PRIMARY KEY,
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    scope TEXT NOT NULL CHECK (scope IN ('goal', 'ticket')),
    goal_id TEXT,
    ticket_id TEXT,
    reason TEXT NOT NULL CHECK (btrim(reason) <> ''),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    FOREIGN KEY (org_id, goal_id) REFERENCES goals (org_id, id) ON DELETE CASCADE,
    FOREIGN KEY (org_id, ticket_id) REFERENCES tickets (org_id, id) ON DELETE CASCADE,
    CHECK (
        (scope = 'goal' AND goal_id IS NOT NULL AND ticket_id IS NULL)
        OR (scope = 'ticket' AND ticket_id IS NOT NULL AND goal_id IS NULL)
    )
);

CREATE UNIQUE INDEX idx_stop_controls_goal
    ON stop_controls (goal_id)
    WHERE scope = 'goal';

CREATE UNIQUE INDEX idx_stop_controls_ticket
    ON stop_controls (ticket_id)
    WHERE scope = 'ticket';

CREATE TABLE decision_cards (
    id TEXT PRIMARY KEY,
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    project_id TEXT NOT NULL,
    goal_id TEXT,
    ticket_id TEXT,
    requested_by TEXT,
    title TEXT NOT NULL CHECK (btrim(title) <> ''),
    card_kind TEXT NOT NULL CHECK (
        card_kind IN (
            'clarification_question',
            'plan_action_approval',
            'infra_exact_plan_approval',
            'escalation_hold_resolution'
        )
    ),
    payload JSONB NOT NULL,
    resolution JSONB,
    resolved_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (org_id, id),
    UNIQUE (org_id, project_id, id),
    FOREIGN KEY (org_id, project_id) REFERENCES project_policies (org_id, project_id) ON DELETE RESTRICT,
    FOREIGN KEY (org_id, project_id, goal_id) REFERENCES goals (org_id, project_id, id) ON DELETE RESTRICT,
    FOREIGN KEY (org_id, project_id, ticket_id) REFERENCES tickets (org_id, project_id, id) ON DELETE RESTRICT,
    FOREIGN KEY (org_id, project_id, goal_id, ticket_id) REFERENCES tickets (org_id, project_id, goal_id, id) ON DELETE RESTRICT,
    FOREIGN KEY (org_id, requested_by) REFERENCES agents (org_id, id) ON DELETE RESTRICT,
    CHECK (
        jsonb_typeof(payload) = 'object'
        AND payload->>'kind' IS NOT NULL
        AND payload->>'kind' = card_kind
    ),
    CHECK ((resolution IS NULL) = (resolved_at IS NULL))
);

CREATE INDEX idx_decision_cards_org_pending
    ON decision_cards (org_id, created_at ASC)
    WHERE resolution IS NULL;

CREATE TABLE pending_questions (
    id TEXT PRIMARY KEY CHECK (btrim(id) <> ''),
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    project_id TEXT NOT NULL,
    goal_id TEXT,
    ticket_id TEXT,
    execution_id TEXT,
    decision_card_id TEXT,
    asked_by TEXT,
    question TEXT NOT NULL CHECK (btrim(question) <> ''),
    options TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    status TEXT NOT NULL DEFAULT 'pending' CHECK (
        status IN ('pending', 'answered', 'dismissed', 'expired')
    ),
    answer TEXT,
    answered_by TEXT,
    answered_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    FOREIGN KEY (org_id, project_id) REFERENCES project_policies (org_id, project_id) ON DELETE RESTRICT,
    FOREIGN KEY (org_id, project_id, goal_id) REFERENCES goals (org_id, project_id, id) ON DELETE RESTRICT,
    FOREIGN KEY (org_id, project_id, ticket_id) REFERENCES tickets (org_id, project_id, id) ON DELETE RESTRICT,
    FOREIGN KEY (org_id, project_id, goal_id, ticket_id) REFERENCES tickets (org_id, project_id, goal_id, id) ON DELETE RESTRICT,
    FOREIGN KEY (org_id, goal_id, ticket_id, execution_id) REFERENCES execution_runs (org_id, goal_id, ticket_id, id) ON DELETE RESTRICT,
    FOREIGN KEY (org_id, project_id, decision_card_id) REFERENCES decision_cards (org_id, project_id, id) ON DELETE RESTRICT,
    FOREIGN KEY (org_id, asked_by) REFERENCES agents (org_id, id) ON DELETE RESTRICT,
    CHECK (execution_id IS NULL OR (goal_id IS NOT NULL AND ticket_id IS NOT NULL)),
    CHECK (
        (
            status = 'answered'
            AND answer IS NOT NULL AND btrim(answer) <> ''
            AND answered_by IS NOT NULL AND btrim(answered_by) <> ''
            AND answered_at IS NOT NULL
        )
        OR (
            status <> 'answered'
            AND answer IS NULL
            AND answered_by IS NULL
            AND answered_at IS NULL
        )
    ),
    CHECK (asked_by IS NULL OR answered_by IS NULL OR lower(asked_by) <> lower(answered_by))
);

CREATE INDEX idx_pending_questions_org_status
    ON pending_questions (org_id, status, created_at ASC);

CREATE TABLE review_gates (
    repository TEXT NOT NULL CHECK (btrim(repository) <> ''),
    pr_number BIGINT NOT NULL CHECK (pr_number > 0),
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    ticket_id TEXT,
    author TEXT NOT NULL CHECK (btrim(author) <> ''),
    head_sha TEXT NOT NULL CHECK (
        head_sha ~ '^([0-9a-f]{40}|[0-9a-f]{64})$'
        AND head_sha !~ '^0+$'
    ),
    head_generation BIGINT NOT NULL DEFAULT 0 CHECK (head_generation >= 0),
    head_history TEXT[] NOT NULL,
    required_approvals INTEGER NOT NULL DEFAULT 1 CHECK (required_approvals >= 1),
    block_on_request_changes BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (repository, pr_number),
    FOREIGN KEY (org_id, ticket_id) REFERENCES tickets (org_id, id) ON DELETE RESTRICT,
    CHECK (
        cardinality(head_history) = head_generation + 1
        AND array_lower(head_history, 1) = 1
        AND head_history[cardinality(head_history)] IS NOT NULL
        AND head_history[cardinality(head_history)] = head_sha
    )
);

CREATE INDEX idx_review_gates_org_ticket ON review_gates (org_id, ticket_id) WHERE ticket_id IS NOT NULL;

CREATE TABLE review_records (
    id TEXT PRIMARY KEY,
    repository TEXT NOT NULL,
    pr_number BIGINT NOT NULL,
    reviewer TEXT NOT NULL CHECK (btrim(reviewer) <> ''),
    commit_sha TEXT NOT NULL CHECK (
        commit_sha ~ '^([0-9a-f]{40}|[0-9a-f]{64})$'
        AND commit_sha !~ '^0+$'
    ),
    verdict TEXT NOT NULL CHECK (verdict IN ('APPROVE', 'COMMENT', 'REQUEST_CHANGES')),
    submitted_seq BIGINT NOT NULL CHECK (submitted_seq > 0),
    head_generation BIGINT NOT NULL CHECK (head_generation >= 0),
    summary TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    FOREIGN KEY (repository, pr_number) REFERENCES review_gates (repository, pr_number) ON DELETE CASCADE,
    UNIQUE (repository, pr_number, reviewer, submitted_seq)
);

CREATE INDEX idx_review_records_pr_generation
    ON review_records (repository, pr_number, head_generation, submitted_seq);

CREATE TABLE artifact_references (
    id TEXT PRIMARY KEY CHECK (btrim(id) <> ''),
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    project_id TEXT,
    goal_id TEXT,
    ticket_id TEXT,
    execution_id TEXT,
    kind TEXT NOT NULL CHECK (btrim(kind) <> ''),
    object_key TEXT NOT NULL UNIQUE CHECK (btrim(object_key) <> ''),
    content_type TEXT NOT NULL CHECK (btrim(content_type) <> ''),
    size_bytes BIGINT NOT NULL CHECK (size_bytes >= 0),
    sha256 TEXT NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMPTZ,
    FOREIGN KEY (org_id, project_id) REFERENCES project_policies (org_id, project_id) ON DELETE RESTRICT,
    FOREIGN KEY (org_id, project_id, goal_id) REFERENCES goals (org_id, project_id, id) ON DELETE RESTRICT,
    FOREIGN KEY (org_id, project_id, goal_id, ticket_id) REFERENCES tickets (org_id, project_id, goal_id, id) ON DELETE RESTRICT,
    FOREIGN KEY (org_id, goal_id, ticket_id, execution_id) REFERENCES execution_runs (org_id, goal_id, ticket_id, id) ON DELETE RESTRICT,
    CHECK (goal_id IS NULL OR project_id IS NOT NULL),
    CHECK (ticket_id IS NULL OR (project_id IS NOT NULL AND goal_id IS NOT NULL)),
    CHECK (execution_id IS NULL OR (project_id IS NOT NULL AND goal_id IS NOT NULL AND ticket_id IS NOT NULL))
);

CREATE INDEX idx_artifact_references_execution ON artifact_references (execution_id) WHERE execution_id IS NOT NULL;
CREATE INDEX idx_artifact_references_ticket ON artifact_references (ticket_id) WHERE ticket_id IS NOT NULL;
CREATE INDEX idx_artifact_references_expires ON artifact_references (expires_at) WHERE expires_at IS NOT NULL;

CREATE TABLE owner_sessions (
    session_id TEXT PRIMARY KEY,
    token_hash BYTEA NOT NULL UNIQUE CHECK (octet_length(token_hash) = 32),
    kind TEXT NOT NULL CHECK (kind IN ('web_cookie', 'native_bearer')),
    subject TEXT NOT NULL CHECK (btrim(subject) <> ''),
    email TEXT,
    name TEXT,
    csrf_token_hash BYTEA CHECK (csrf_token_hash IS NULL OR octet_length(csrf_token_hash) = 32),
    created_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    revoked_at TIMESTAMPTZ,
    CHECK (expires_at > created_at),
    CHECK (
        (kind = 'web_cookie' AND csrf_token_hash IS NOT NULL)
        OR (kind = 'native_bearer' AND csrf_token_hash IS NULL)
    )
);

CREATE INDEX idx_owner_sessions_subject_active
    ON owner_sessions (subject)
    WHERE revoked_at IS NULL;

CREATE INDEX idx_owner_sessions_expires_at ON owner_sessions (expires_at);

CREATE TABLE worker_tokens (
    token_id TEXT PRIMARY KEY,
    token_hash BYTEA NOT NULL UNIQUE CHECK (octet_length(token_hash) = 32),
    org_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    label TEXT,
    created_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    revoked_at TIMESTAMPTZ,
    FOREIGN KEY (org_id, agent_id) REFERENCES agents (org_id, id) ON DELETE CASCADE,
    CHECK (expires_at > created_at)
);

CREATE INDEX idx_worker_tokens_org_agent ON worker_tokens (org_id, agent_id, created_at ASC);
CREATE INDEX idx_worker_tokens_expires_at ON worker_tokens (expires_at);
