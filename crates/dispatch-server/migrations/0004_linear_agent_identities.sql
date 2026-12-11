-- Per-agent Linear `actor=app` OAuth identity registrations (non-secret metadata only).
-- All tables are unqualified so isolated test schemas and custom search_path work cleanly.

CREATE TABLE linear_agent_identities (
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    agent_id TEXT NOT NULL,
    linear_app_id TEXT NOT NULL CHECK (btrim(linear_app_id) <> ''),
    linear_actor_id TEXT NOT NULL CHECK (btrim(linear_actor_id) <> ''),
    oauth_client_id TEXT NOT NULL CHECK (btrim(oauth_client_id) <> ''),
    mention_handle TEXT NOT NULL CHECK (
        mention_handle = lower(mention_handle)
        AND mention_handle ~ '^[a-z0-9][a-z0-9._-]{0,63}$'
        AND mention_handle NOT LIKE '%..%'
        AND right(mention_handle, 1) <> '.'
    ),
    oauth_scopes TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[] CHECK (
        array_position(oauth_scopes, NULL) IS NULL
    ),
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (org_id, agent_id),
    UNIQUE (org_id, linear_actor_id),
    FOREIGN KEY (org_id, agent_id) REFERENCES agents (org_id, id) ON DELETE CASCADE
);

CREATE UNIQUE INDEX idx_linear_agent_identities_org_lower_handle
    ON linear_agent_identities (org_id, lower(mention_handle));

CREATE INDEX idx_linear_agent_identities_org_app
    ON linear_agent_identities (org_id, linear_app_id);
