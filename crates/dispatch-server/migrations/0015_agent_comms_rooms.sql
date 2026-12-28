-- Structured agent-to-agent communication rooms, team leads, async @mention turns,
-- and durable room event streams.
-- All statements are unqualified so isolated test schemas and custom search_path work cleanly.

ALTER TABLE agents
    ADD CONSTRAINT agents_org_team_id_key UNIQUE (org_id, team_id, id);

ALTER TABLE teams
    ADD COLUMN lead_agent_id TEXT;

ALTER TABLE teams
    ADD CONSTRAINT teams_org_team_lead_agent_fkey
        FOREIGN KEY (org_id, id, lead_agent_id)
        REFERENCES agents (org_id, team_id, id)
        ON DELETE SET NULL (lead_agent_id);

CREATE INDEX idx_teams_org_lead_agent
    ON teams (org_id, lead_agent_id)
    WHERE lead_agent_id IS NOT NULL;

CREATE TABLE agent_comms_rooms (
    id TEXT PRIMARY KEY CHECK (btrim(id) <> ''),
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    title TEXT NOT NULL CHECK (btrim(title) <> '' AND char_length(title) <= 160),
    topic TEXT NOT NULL DEFAULT '' CHECK (char_length(topic) <= 1000),
    kind TEXT NOT NULL CHECK (kind IN ('intra_team', 'cross_team')),
    status TEXT NOT NULL DEFAULT 'active' CHECK (
        status IN ('active', 'paused', 'needs_owner_input', 'closed')
    ),
    pause_reason TEXT CHECK (pause_reason IS NULL OR btrim(pause_reason) <> ''),
    created_by_agent_id TEXT,
    created_by_owner BOOLEAN NOT NULL DEFAULT FALSE,
    parent_chat_session_id TEXT,
    product_id TEXT,
    project_id TEXT,
    ticket_id TEXT,
    turn_count INTEGER NOT NULL DEFAULT 0 CHECK (turn_count >= 0),
    turn_limit INTEGER NOT NULL DEFAULT 20 CHECK (turn_limit >= 1 AND turn_limit <= 200),
    escalation_card_id TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    closed_at TIMESTAMPTZ,
    UNIQUE (org_id, id),
    FOREIGN KEY (org_id, created_by_agent_id)
        REFERENCES agents (org_id, id) ON DELETE SET NULL (created_by_agent_id),
    FOREIGN KEY (org_id, parent_chat_session_id)
        REFERENCES agent_chat_sessions (org_id, id) ON DELETE SET NULL (parent_chat_session_id),
    FOREIGN KEY (org_id, product_id)
        REFERENCES products (org_id, id) ON DELETE SET NULL (product_id),
    FOREIGN KEY (org_id, project_id)
        REFERENCES projects (org_id, id) ON DELETE SET NULL (project_id),
    FOREIGN KEY (org_id, ticket_id)
        REFERENCES tickets (org_id, id) ON DELETE SET NULL (ticket_id),
    FOREIGN KEY (org_id, escalation_card_id)
        REFERENCES decision_cards (org_id, id) ON DELETE SET NULL (escalation_card_id),
    CHECK ((status = 'closed') = (closed_at IS NOT NULL))
);

CREATE INDEX idx_agent_comms_rooms_org_updated
    ON agent_comms_rooms (org_id, updated_at DESC);

CREATE INDEX idx_agent_comms_rooms_org_status
    ON agent_comms_rooms (org_id, status, updated_at DESC);

CREATE INDEX idx_agent_comms_rooms_parent_chat
    ON agent_comms_rooms (org_id, parent_chat_session_id)
    WHERE parent_chat_session_id IS NOT NULL;

CREATE TABLE agent_comms_participants (
    room_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    invited_by_agent_id TEXT,
    invited_by_owner BOOLEAN NOT NULL DEFAULT FALSE,
    joined_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (room_id, agent_id),
    FOREIGN KEY (org_id, room_id)
        REFERENCES agent_comms_rooms (org_id, id) ON DELETE CASCADE,
    FOREIGN KEY (org_id, agent_id)
        REFERENCES agents (org_id, id) ON DELETE CASCADE,
    FOREIGN KEY (org_id, invited_by_agent_id)
        REFERENCES agents (org_id, id) ON DELETE SET NULL (invited_by_agent_id)
);

CREATE INDEX idx_agent_comms_participants_org_agent
    ON agent_comms_participants (org_id, agent_id);

CREATE TABLE agent_comms_messages (
    id TEXT PRIMARY KEY CHECK (btrim(id) <> ''),
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    room_id TEXT NOT NULL,
    seq BIGINT NOT NULL CHECK (seq > 0),
    sender_kind TEXT NOT NULL CHECK (sender_kind IN ('agent', 'owner', 'system')),
    sender_agent_id TEXT,
    content TEXT NOT NULL CHECK (btrim(content) <> '' AND char_length(content) <= 8192),
    mentioned_agent_ids JSONB NOT NULL DEFAULT '[]'::jsonb CHECK (
        jsonb_typeof(mentioned_agent_ids) = 'array'
        AND jsonb_array_length(mentioned_agent_ids) <= 2
    ),
    model TEXT CHECK (model IS NULL OR btrim(model) <> ''),
    tool_summary_json JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (room_id, seq),
    UNIQUE (org_id, room_id, id),
    FOREIGN KEY (org_id, room_id)
        REFERENCES agent_comms_rooms (org_id, id) ON DELETE CASCADE,
    FOREIGN KEY (org_id, sender_agent_id)
        REFERENCES agents (org_id, id) ON DELETE SET NULL (sender_agent_id)
);

CREATE INDEX idx_agent_comms_messages_org_room_seq
    ON agent_comms_messages (org_id, room_id, seq ASC);

CREATE TABLE agent_comms_turns (
    id TEXT PRIMARY KEY CHECK (btrim(id) <> ''),
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    room_id TEXT NOT NULL,
    target_agent_id TEXT NOT NULL,
    triggered_by_message_id TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'queued' CHECK (
        status IN ('queued', 'running', 'completed', 'failed', 'interrupted', 'cancelled')
    ),
    error_message TEXT CHECK (error_message IS NULL OR btrim(error_message) <> ''),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    UNIQUE (org_id, id),
    UNIQUE (org_id, room_id, id),
    FOREIGN KEY (org_id, room_id)
        REFERENCES agent_comms_rooms (org_id, id) ON DELETE CASCADE,
    FOREIGN KEY (org_id, target_agent_id)
        REFERENCES agents (org_id, id) ON DELETE CASCADE,
    FOREIGN KEY (org_id, room_id, triggered_by_message_id)
        REFERENCES agent_comms_messages (org_id, room_id, id) ON DELETE CASCADE
);

CREATE INDEX idx_agent_comms_turns_org_room_created
    ON agent_comms_turns (org_id, room_id, created_at ASC);

CREATE INDEX idx_agent_comms_turns_org_status
    ON agent_comms_turns (org_id, status, created_at ASC);

CREATE UNIQUE INDEX idx_agent_comms_turns_single_running
    ON agent_comms_turns (room_id)
    WHERE status = 'running';

CREATE TABLE agent_comms_events (
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    room_id TEXT NOT NULL,
    seq BIGINT NOT NULL CHECK (seq > 0),
    turn_id TEXT,
    event_type TEXT NOT NULL CHECK (btrim(event_type) <> ''),
    payload_json JSONB NOT NULL CHECK (jsonb_typeof(payload_json) = 'object'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (room_id, seq),
    FOREIGN KEY (org_id, room_id)
        REFERENCES agent_comms_rooms (org_id, id) ON DELETE CASCADE,
    FOREIGN KEY (org_id, room_id, turn_id)
        REFERENCES agent_comms_turns (org_id, room_id, id) ON DELETE CASCADE
);

CREATE INDEX idx_agent_comms_events_org_room_seq
    ON agent_comms_events (org_id, room_id, seq ASC);

-- Tag room messages authored during a specific `@mention` turn for exact deduplication.
ALTER TABLE agent_comms_messages
    ADD COLUMN turn_id TEXT;

ALTER TABLE agent_comms_messages
    ADD CONSTRAINT agent_comms_messages_turn_fkey
        FOREIGN KEY (org_id, room_id, turn_id)
        REFERENCES agent_comms_turns (org_id, room_id, id)
        ON DELETE SET NULL (turn_id);

-- Explicit server-enforced room/turn scope for ephemeral per-turn comms worker tokens.
ALTER TABLE worker_tokens
    ADD COLUMN comms_room_id TEXT,
    ADD COLUMN comms_turn_id TEXT;

ALTER TABLE worker_tokens
    ADD CONSTRAINT worker_tokens_comms_scope_check
        CHECK ((comms_room_id IS NULL) = (comms_turn_id IS NULL));

ALTER TABLE worker_tokens
    ADD CONSTRAINT worker_tokens_comms_room_fkey
        FOREIGN KEY (org_id, comms_room_id)
        REFERENCES agent_comms_rooms (org_id, id)
        ON DELETE CASCADE;

ALTER TABLE worker_tokens
    ADD CONSTRAINT worker_tokens_comms_turn_fkey
        FOREIGN KEY (org_id, comms_room_id, comms_turn_id)
        REFERENCES agent_comms_turns (org_id, room_id, id)
        ON DELETE CASCADE;
