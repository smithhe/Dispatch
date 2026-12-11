-- Durable Linear bidirectional sync state: team bindings, issue watermarks, and outage outbox.
-- All tables are unqualified so isolated test schemas and custom search_path work cleanly.

CREATE TABLE linear_team_bindings (
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    team_id TEXT NOT NULL,
    linear_team_id TEXT NOT NULL CHECK (btrim(linear_team_id) <> ''),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (org_id, team_id),
    UNIQUE (linear_team_id),
    FOREIGN KEY (org_id, team_id) REFERENCES teams (org_id, id) ON DELETE CASCADE
);

CREATE TABLE linear_sync_watermarks (
    scope_key TEXT PRIMARY KEY CHECK (btrim(scope_key) <> ''),
    last_issue_updated_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE linear_sync_outbox (
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    team_id TEXT NOT NULL,
    ticket_id TEXT NOT NULL,
    linear_issue_id TEXT NOT NULL CHECK (btrim(linear_issue_id) <> ''),
    target_stage TEXT NOT NULL CHECK (
        target_stage IN ('backlog', 'ready', 'in_progress', 'blocked', 'in_review', 'done')
    ),
    target_linear_state_id TEXT NOT NULL CHECK (btrim(target_linear_state_id) <> ''),
    expected_prior_stage TEXT CHECK (
        expected_prior_stage IS NULL
        OR expected_prior_stage IN ('backlog', 'ready', 'in_progress', 'blocked', 'in_review', 'done')
    ),
    had_active_execution BOOLEAN NOT NULL DEFAULT FALSE,
    enqueued_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    coalesced_count INTEGER NOT NULL DEFAULT 0 CHECK (coalesced_count >= 0),
    seq BIGSERIAL NOT NULL,
    PRIMARY KEY (org_id, ticket_id),
    FOREIGN KEY (org_id, team_id) REFERENCES teams (org_id, id) ON DELETE CASCADE,
    FOREIGN KEY (org_id, ticket_id) REFERENCES tickets (org_id, id) ON DELETE CASCADE
);

CREATE INDEX idx_linear_sync_outbox_seq ON linear_sync_outbox (seq ASC);
