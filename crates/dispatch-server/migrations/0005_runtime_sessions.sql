-- Durable runtime session handles and guardrail timer anchors for coordinator restart recovery.
-- All tables are unqualified so isolated test schemas and custom search_path work cleanly.

CREATE TABLE runtime_sessions (
    execution_id TEXT PRIMARY KEY REFERENCES execution_runs (id) ON DELETE CASCADE,
    handle_json JSONB NOT NULL CHECK (jsonb_typeof(handle_json) = 'object'),
    started_at TIMESTAMPTZ NOT NULL,
    last_activity_at TIMESTAMPTZ NOT NULL,
    last_accounted_at TIMESTAMPTZ NOT NULL,
    next_checkpoint_secs BIGINT NOT NULL CHECK (next_checkpoint_secs > 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_runtime_sessions_started_at
    ON runtime_sessions (started_at ASC, execution_id ASC);
