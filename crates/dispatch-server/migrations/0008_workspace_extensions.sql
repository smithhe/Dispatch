-- Additive Atlas workspace extensions:
-- 1. Optional agent runtime model/profile metadata (`agents.model`, `agents.profile`).
-- 2. Generic per-repo auto-merge opt-in list on project policies (`project_policies.auto_merge_repositories`).
-- 3. Structured Decision Inbox metadata (`decision_cards.inbox_metadata`) for rich human-action cards.
-- 4. Optional narrowed per-goal guardrail ceilings (`goals.max_active_secs`, `goals.max_attempts`,
--    `goals.max_review_rounds`, either all NULL or all positive).
-- 5. Per-block-cycle rejection hold flag on tickets (`tickets.decision_rejection_hold`) so
--    resolving a sibling decision card cannot auto-unblock a ticket whose prior card was rejected.
-- All statements are unqualified so isolated test schemas and custom search_path work cleanly.

ALTER TABLE agents
    ADD COLUMN model TEXT CHECK (model IS NULL OR btrim(model) <> ''),
    ADD COLUMN profile TEXT CHECK (profile IS NULL OR btrim(profile) <> '');

ALTER TABLE project_policies
    ADD COLUMN auto_merge_repositories TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[];

ALTER TABLE decision_cards
    ADD COLUMN inbox_metadata JSONB NOT NULL DEFAULT '{}'::jsonb
        CHECK (jsonb_typeof(inbox_metadata) = 'object');

ALTER TABLE goals
    ADD COLUMN max_active_secs BIGINT CHECK (max_active_secs IS NULL OR max_active_secs > 0),
    ADD COLUMN max_attempts INTEGER CHECK (max_attempts IS NULL OR max_attempts > 0),
    ADD COLUMN max_review_rounds INTEGER CHECK (max_review_rounds IS NULL OR max_review_rounds > 0),
    ADD CONSTRAINT goals_guardrails_all_or_none CHECK (
        (max_active_secs IS NULL) = (max_attempts IS NULL)
        AND (max_active_secs IS NULL) = (max_review_rounds IS NULL)
    );

ALTER TABLE tickets
    ADD COLUMN decision_rejection_hold BOOLEAN NOT NULL DEFAULT FALSE,
    ADD CONSTRAINT tickets_decision_rejection_hold_requires_blocked
        CHECK (stage = 'blocked' OR NOT decision_rejection_hold);
