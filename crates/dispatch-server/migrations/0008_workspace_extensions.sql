-- Additive Atlas workspace extensions:
-- 1. Optional agent runtime model/profile metadata (`agents.model`, `agents.profile`).
-- 2. Generic per-repo auto-merge opt-in list on project policies (`project_policies.auto_merge_repositories`).
-- 3. Structured Decision Inbox metadata (`decision_cards.inbox_metadata`) for rich human-action cards.
-- All statements are unqualified so isolated test schemas and custom search_path work cleanly.

ALTER TABLE agents
    ADD COLUMN model TEXT CHECK (model IS NULL OR btrim(model) <> ''),
    ADD COLUMN profile TEXT CHECK (profile IS NULL OR btrim(profile) <> '');

ALTER TABLE project_policies
    ADD COLUMN auto_merge_repositories TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[];

ALTER TABLE decision_cards
    ADD COLUMN inbox_metadata JSONB NOT NULL DEFAULT '{}'::jsonb
        CHECK (jsonb_typeof(inbox_metadata) = 'object');
