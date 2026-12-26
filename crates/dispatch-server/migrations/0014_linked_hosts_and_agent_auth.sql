-- Linked remote hosts, one-time host pairing tokens, and per-agent single-harness auth state.
-- All statements are unqualified so isolated test schemas and custom search_path work cleanly.

CREATE TABLE linked_hosts (
    id TEXT NOT NULL CHECK (btrim(id) <> ''),
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    name TEXT NOT NULL CHECK (btrim(name) <> ''),
    kind TEXT NOT NULL CHECK (kind IN ('local', 'remote')),
    token_hash TEXT UNIQUE,
    status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'revoked')),
    hostname TEXT,
    os TEXT,
    arch TEXT,
    daemon_version TEXT,
    installed_runtimes_json JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(installed_runtimes_json) = 'object'),
    max_concurrent_runs INTEGER CHECK (max_concurrent_runs IS NULL OR max_concurrent_runs >= 1),
    last_seen_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (org_id, id),
    CHECK (kind <> 'remote' OR (token_hash IS NOT NULL AND btrim(token_hash) <> ''))
);

CREATE INDEX idx_linked_hosts_org_status ON linked_hosts (org_id, status);
CREATE UNIQUE INDEX idx_linked_hosts_remote_id ON linked_hosts (id) WHERE kind = 'remote';
CREATE INDEX idx_agents_org_host ON agents (org_id, host_id) WHERE host_id IS NOT NULL;

CREATE TABLE host_pairing_tokens (
    id TEXT PRIMARY KEY CHECK (btrim(id) <> ''),
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    token_hash TEXT NOT NULL UNIQUE CHECK (btrim(token_hash) <> ''),
    label TEXT,
    expires_at TIMESTAMPTZ NOT NULL,
    consumed_at TIMESTAMPTZ,
    consumed_host_id TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK ((consumed_at IS NULL) = (consumed_host_id IS NULL)),
    CHECK (consumed_host_id IS NULL OR btrim(consumed_host_id) <> '')
);

CREATE INDEX idx_host_pairing_tokens_org_expires ON host_pairing_tokens (org_id, expires_at);

CREATE TABLE agent_harness_auth (
    agent_id TEXT PRIMARY KEY CHECK (btrim(agent_id) <> ''),
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    runtime_kind TEXT NOT NULL CHECK (runtime_kind IN ('codex', 'cursor_cloud', 'antigravity')),
    mode TEXT NOT NULL CHECK (btrim(mode) <> ''),
    config_json JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(config_json) = 'object'),
    encrypted_secret_blob BYTEA,
    secret_nonce BYTEA,
    account_hint TEXT,
    last_verified_at TIMESTAMPTZ,
    last_status TEXT CHECK (
        last_status IS NULL
        OR last_status IN ('connected', 'auth_required', 'binary_missing', 'host_offline', 'unconfigured', 'error')
    ),
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    FOREIGN KEY (org_id, agent_id) REFERENCES agents (org_id, id) ON DELETE CASCADE,
    CHECK (
        (encrypted_secret_blob IS NULL AND secret_nonce IS NULL)
        OR (
            encrypted_secret_blob IS NOT NULL
            AND secret_nonce IS NOT NULL
            AND octet_length(secret_nonce) = 12
        )
    )
);

CREATE INDEX idx_agent_harness_auth_org ON agent_harness_auth (org_id);

-- Widen chat autonomy mode CHECK constraints from 0012 to include harness-gated `auto_approve`
-- and `full_access`.
ALTER TABLE agents DROP CONSTRAINT agents_chat_autonomy_mode_check;
ALTER TABLE agents ADD CONSTRAINT agents_chat_autonomy_mode_check CHECK (
    chat_autonomy_mode IN (
        'plan_read_only',
        'approval_required',
        'auto_edit',
        'auto_approve',
        'full_access'
    )
);

ALTER TABLE agent_chat_sessions DROP CONSTRAINT agent_chat_sessions_autonomy_override_check;
ALTER TABLE agent_chat_sessions ADD CONSTRAINT agent_chat_sessions_autonomy_override_check CHECK (
    autonomy_override IS NULL
    OR autonomy_override IN (
        'plan_read_only',
        'approval_required',
        'auto_edit',
        'auto_approve',
        'full_access'
    )
);

-- Org-wide per-harness allowed-models policy. Empty `allowed_models` (or no row) means
-- unrestricted (all live models discovered from the harness are permitted).
CREATE TABLE org_runtime_model_policies (
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    runtime_kind TEXT NOT NULL CHECK (runtime_kind IN ('codex', 'cursor_cloud', 'antigravity')),
    allowed_models TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (org_id, runtime_kind)
);
