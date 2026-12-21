-- Org-scoped runtime provider setup configurations and encrypted secret storage.
-- All statements are unqualified so isolated test schemas and custom search_path work cleanly.

CREATE TABLE runtime_provider_configs (
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    runtime_kind TEXT NOT NULL CHECK (runtime_kind IN ('codex', 'cursor_cloud', 'antigravity')),
    mode TEXT NOT NULL CHECK (btrim(mode) <> ''),
    config_json JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(config_json) = 'object'),
    encrypted_secret_blob BYTEA,
    secret_nonce BYTEA,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    last_verified_at TIMESTAMPTZ,
    last_status TEXT CHECK (
        last_status IS NULL
        OR last_status IN ('connected', 'auth_required', 'binary_missing', 'unconfigured', 'error')
    ),
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (org_id, runtime_kind),
    CHECK (
        (encrypted_secret_blob IS NULL AND secret_nonce IS NULL)
        OR (
            encrypted_secret_blob IS NOT NULL
            AND secret_nonce IS NOT NULL
            AND octet_length(secret_nonce) = 12
        )
    )
);

CREATE INDEX idx_runtime_provider_configs_org
    ON runtime_provider_configs (org_id, runtime_kind);
