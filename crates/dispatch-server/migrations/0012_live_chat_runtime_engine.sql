-- Live harness-backed chat runtime engine: per-agent hire-time autonomy modes,
-- thread organization metadata, opt-in repository/worktree binding, durable event-sourced
-- turns and events, and reusable runtime session handles.
-- All statements are unqualified so isolated test schemas and custom search_path work cleanly.

ALTER TABLE agents
    ADD COLUMN chat_autonomy_mode TEXT NOT NULL DEFAULT 'approval_required'
        CHECK (chat_autonomy_mode IN ('plan_read_only', 'approval_required', 'auto_edit'));

ALTER TABLE agent_chat_sessions
    ADD COLUMN snoozed_until TIMESTAMPTZ,
    ADD COLUMN last_read_seq BIGINT NOT NULL DEFAULT 0 CHECK (last_read_seq >= 0),
    ADD COLUMN needs_attention BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN repository TEXT CHECK (repository IS NULL OR btrim(repository) <> ''),
    ADD COLUMN base_ref TEXT CHECK (base_ref IS NULL OR btrim(base_ref) <> ''),
    ADD COLUMN worktree_path TEXT CHECK (worktree_path IS NULL OR btrim(worktree_path) <> ''),
    ADD COLUMN autonomy_override TEXT CHECK (
        autonomy_override IS NULL
        OR autonomy_override IN ('plan_read_only', 'approval_required', 'auto_edit')
    ),
    ADD CONSTRAINT agent_chat_sessions_repo_requires_product
        CHECK (repository IS NULL OR product_id IS NOT NULL),
    ADD CONSTRAINT agent_chat_sessions_base_ref_requires_repo
        CHECK (base_ref IS NULL OR repository IS NOT NULL);

CREATE INDEX idx_agent_chat_sessions_org_attention
    ON agent_chat_sessions (org_id, needs_attention, snoozed_until);

ALTER TABLE agent_chat_messages
    ADD CONSTRAINT agent_chat_messages_org_session_id_key UNIQUE (org_id, session_id, id);

CREATE TABLE agent_chat_turns (
    id TEXT PRIMARY KEY CHECK (btrim(id) <> ''),
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    session_id TEXT NOT NULL,
    turn_seq BIGINT NOT NULL CHECK (turn_seq > 0),
    mode TEXT NOT NULL CHECK (mode IN ('send', 'steer')),
    status TEXT NOT NULL CHECK (
        status IN ('queued', 'running', 'completed', 'interrupted', 'failed', 'unavailable')
    ),
    owner_message_id TEXT,
    agent_message_id TEXT,
    checkpoint_ref TEXT CHECK (checkpoint_ref IS NULL OR btrim(checkpoint_ref) <> ''),
    error_summary TEXT CHECK (error_summary IS NULL OR btrim(error_summary) <> ''),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    UNIQUE (org_id, id),
    UNIQUE (org_id, session_id, id),
    UNIQUE (session_id, turn_seq),
    FOREIGN KEY (org_id, session_id)
        REFERENCES agent_chat_sessions (org_id, id) ON DELETE CASCADE,
    FOREIGN KEY (org_id, session_id, owner_message_id)
        REFERENCES agent_chat_messages (org_id, session_id, id) ON DELETE SET NULL (owner_message_id),
    FOREIGN KEY (org_id, session_id, agent_message_id)
        REFERENCES agent_chat_messages (org_id, session_id, id) ON DELETE SET NULL (agent_message_id)
);

CREATE INDEX idx_agent_chat_turns_org_session_seq
    ON agent_chat_turns (org_id, session_id, turn_seq ASC);

CREATE INDEX idx_agent_chat_turns_org_status
    ON agent_chat_turns (org_id, status, created_at ASC);

CREATE UNIQUE INDEX idx_agent_chat_turns_single_running
    ON agent_chat_turns (session_id)
    WHERE status = 'running';

CREATE TABLE agent_chat_events (
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    session_id TEXT NOT NULL,
    seq BIGINT NOT NULL CHECK (seq > 0),
    turn_id TEXT,
    event_type TEXT NOT NULL CHECK (btrim(event_type) <> ''),
    payload_json JSONB NOT NULL CHECK (jsonb_typeof(payload_json) = 'object'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (session_id, seq),
    FOREIGN KEY (org_id, session_id)
        REFERENCES agent_chat_sessions (org_id, id) ON DELETE CASCADE,
    FOREIGN KEY (org_id, session_id, turn_id)
        REFERENCES agent_chat_turns (org_id, session_id, id) ON DELETE CASCADE
);

CREATE INDEX idx_agent_chat_events_org_session_seq
    ON agent_chat_events (org_id, session_id, seq ASC);

CREATE TABLE agent_chat_runtime_handles (
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    session_id TEXT NOT NULL PRIMARY KEY,
    runtime_kind TEXT NOT NULL CHECK (runtime_kind IN ('codex', 'cursor_cloud', 'antigravity')),
    handle_json JSONB NOT NULL CHECK (jsonb_typeof(handle_json) = 'object'),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    FOREIGN KEY (org_id, session_id)
        REFERENCES agent_chat_sessions (org_id, id) ON DELETE CASCADE
);
