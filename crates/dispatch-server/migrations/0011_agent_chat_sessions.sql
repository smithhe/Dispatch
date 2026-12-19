-- Persistent interactive agent chat sessions and ordered message transcripts.
-- Supports workspace-wide, product-scoped, project-scoped, and ticket-scoped direct agent
-- conversations with pinning, archiving, and composite org-scoped referential integrity.
-- All statements are unqualified so isolated test schemas and custom search_path work cleanly.

CREATE TABLE agent_chat_sessions (
    id TEXT PRIMARY KEY CHECK (btrim(id) <> ''),
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    agent_id TEXT NOT NULL,
    scope_kind TEXT NOT NULL CHECK (scope_kind IN ('workspace', 'product', 'project', 'ticket')),
    product_id TEXT,
    project_id TEXT,
    ticket_id TEXT,
    title TEXT NOT NULL CHECK (btrim(title) <> '' AND char_length(title) <= 160),
    pinned BOOLEAN NOT NULL DEFAULT FALSE,
    status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'archived')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_message_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (org_id, id),
    FOREIGN KEY (org_id, agent_id) REFERENCES agents (org_id, id) ON DELETE RESTRICT,
    FOREIGN KEY (org_id, product_id) REFERENCES products (org_id, id) ON DELETE CASCADE,
    FOREIGN KEY (org_id, project_id) REFERENCES projects (org_id, id) ON DELETE CASCADE,
    FOREIGN KEY (org_id, product_id, project_id)
        REFERENCES projects (org_id, product_id, id) ON DELETE CASCADE,
    FOREIGN KEY (org_id, ticket_id) REFERENCES tickets (org_id, id) ON DELETE CASCADE,
    FOREIGN KEY (org_id, product_id, project_id, ticket_id)
        REFERENCES tickets (org_id, product_id, project_id, id) ON DELETE CASCADE,
    CHECK (
        (scope_kind = 'workspace' AND product_id IS NULL AND project_id IS NULL AND ticket_id IS NULL)
        OR (scope_kind = 'product' AND product_id IS NOT NULL AND project_id IS NULL AND ticket_id IS NULL)
        OR (scope_kind = 'project' AND product_id IS NOT NULL AND project_id IS NOT NULL AND ticket_id IS NULL)
        OR (scope_kind = 'ticket' AND product_id IS NOT NULL AND project_id IS NOT NULL AND ticket_id IS NOT NULL)
    )
);

CREATE INDEX idx_agent_chat_sessions_org_scope_product
    ON agent_chat_sessions (org_id, scope_kind, product_id, pinned DESC, last_message_at DESC);

CREATE INDEX idx_agent_chat_sessions_org_agent
    ON agent_chat_sessions (org_id, agent_id, pinned DESC, last_message_at DESC);

CREATE TABLE agent_chat_messages (
    id TEXT PRIMARY KEY CHECK (btrim(id) <> ''),
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    session_id TEXT NOT NULL,
    seq BIGINT NOT NULL CHECK (seq > 0),
    role TEXT NOT NULL CHECK (role IN ('owner', 'agent', 'system')),
    content TEXT NOT NULL CHECK (btrim(content) <> '' AND char_length(content) <= 8192),
    model TEXT CHECK (model IS NULL OR btrim(model) <> ''),
    status TEXT NOT NULL DEFAULT 'completed' CHECK (status IN ('completed', 'unavailable', 'error')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (session_id, seq),
    FOREIGN KEY (org_id, session_id) REFERENCES agent_chat_sessions (org_id, id) ON DELETE CASCADE
);

CREATE INDEX idx_agent_chat_messages_org_session_seq
    ON agent_chat_messages (org_id, session_id, seq ASC);
