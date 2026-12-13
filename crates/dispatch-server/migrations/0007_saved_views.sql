-- Persisted owner Kanban board saved views (filter sets + layout mode).
-- All tables are created unqualified so isolated test schemas and custom search_path work cleanly.

CREATE TABLE saved_views (
    id TEXT PRIMARY KEY CHECK (btrim(id) <> ''),
    org_id TEXT NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    name TEXT NOT NULL CHECK (btrim(name) <> ''),
    layout TEXT NOT NULL DEFAULT 'board' CHECK (layout IN ('board', 'list')),
    filters JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(filters) = 'object'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (org_id, id)
);

CREATE INDEX idx_saved_views_org_created
    ON saved_views (org_id, created_at ASC, id ASC);
