-- Align PostgreSQL terminology to Organization -> Product -> Project -> Ticket:
--   1. Rename former `project_*` policy tables/columns (`project_policies`, `project_id`)
--      to `product_*` (`product_policies`, `product_id`) FIRST to avoid intermediate collisions.
--   2. Rename former `goal_*` tables/columns/constraints/indexes/values (`goals`, `goal_scopes`,
--      `goal_id`, stop scope `'goal'`) to `project_*` (`projects`, `project_scopes`, `project_id`,
--      stop scope `'project'`).
--   3. Migrate persisted JSONB filter keys in `saved_views.filters` atomically
--      (`project_id` -> `product_id`, `goal_id` -> `project_id`).
-- All statements are unqualified so isolated test schemas and custom search_path work cleanly.

-- ---------------------------------------------------------------------------
-- Phase 1: Rename former Project (policy parent) -> Product
-- ---------------------------------------------------------------------------

ALTER TABLE project_policies RENAME TO product_policies;
ALTER TABLE project_policy_environments RENAME TO product_policy_environments;

ALTER TABLE product_policies RENAME COLUMN project_id TO product_id;
ALTER TABLE product_policy_environments RENAME COLUMN project_id TO product_id;
ALTER TABLE goals RENAME COLUMN project_id TO product_id;
ALTER TABLE goal_scopes RENAME COLUMN project_id TO product_id;
ALTER TABLE routines RENAME COLUMN project_id TO product_id;
ALTER TABLE tickets RENAME COLUMN project_id TO product_id;
ALTER TABLE subtask_scopes RENAME COLUMN project_id TO product_id;
ALTER TABLE decision_cards RENAME COLUMN project_id TO product_id;
ALTER TABLE pending_questions RENAME COLUMN project_id TO product_id;
ALTER TABLE artifact_references RENAME COLUMN project_id TO product_id;

ALTER TABLE product_policies
    RENAME CONSTRAINT project_policies_pkey TO product_policies_pkey;
ALTER TABLE product_policies
    RENAME CONSTRAINT project_policies_org_id_project_id_key TO product_policies_org_id_product_id_key;
ALTER TABLE product_policy_environments
    RENAME CONSTRAINT project_policy_environments_pkey TO product_policy_environments_pkey;

-- ---------------------------------------------------------------------------
-- Phase 2: Rename former Goal -> Project
-- ---------------------------------------------------------------------------

ALTER TABLE goals RENAME TO projects;
ALTER TABLE goal_scopes RENAME TO project_scopes;
ALTER TABLE goal_scope_environments RENAME TO project_scope_environments;

ALTER TABLE project_scopes RENAME COLUMN goal_id TO project_id;
ALTER TABLE project_scope_environments RENAME COLUMN goal_id TO project_id;
ALTER TABLE routines RENAME COLUMN goal_id TO project_id;
ALTER TABLE tickets RENAME COLUMN goal_id TO project_id;
ALTER TABLE subtask_scopes RENAME COLUMN goal_id TO project_id;
ALTER TABLE execution_runs RENAME COLUMN goal_id TO project_id;
ALTER TABLE stop_controls RENAME COLUMN goal_id TO project_id;
ALTER TABLE decision_cards RENAME COLUMN goal_id TO project_id;
ALTER TABLE pending_questions RENAME COLUMN goal_id TO project_id;
ALTER TABLE artifact_references RENAME COLUMN goal_id TO project_id;

ALTER TABLE projects
    RENAME CONSTRAINT goals_pkey TO projects_pkey;
ALTER TABLE projects
    RENAME CONSTRAINT goals_org_id_id_key TO projects_org_id_id_key;
ALTER TABLE projects
    RENAME CONSTRAINT goals_org_id_project_id_id_key TO projects_org_id_product_id_id_key;
ALTER TABLE projects
    RENAME CONSTRAINT goals_guardrails_all_or_none TO projects_guardrails_all_or_none;

ALTER TABLE project_scopes
    RENAME CONSTRAINT goal_scopes_pkey TO project_scopes_pkey;
ALTER TABLE project_scopes
    RENAME CONSTRAINT goal_scopes_org_id_project_id_goal_id_key TO project_scopes_org_id_product_id_project_id_key;

ALTER TABLE project_scope_environments
    RENAME CONSTRAINT goal_scope_environments_pkey TO project_scope_environments_pkey;

ALTER INDEX idx_goals_org_project RENAME TO idx_projects_org_product;
ALTER INDEX idx_tickets_goal_parent RENAME TO idx_tickets_project_parent;
ALTER INDEX idx_execution_runs_goal_outcome RENAME TO idx_execution_runs_project_outcome;

-- Update `execution_runs.stop_requested` CHECK constraint and values ('goal' -> 'project').
DO $$
DECLARE
    constraint_record RECORD;
BEGIN
    FOR constraint_record IN
        SELECT conname
        FROM pg_constraint
        WHERE conrelid = 'execution_runs'::regclass
          AND contype = 'c'
          AND pg_get_constraintdef(oid) ILIKE '%goal%'
    LOOP
        EXECUTE format(
            'ALTER TABLE execution_runs DROP CONSTRAINT %I',
            constraint_record.conname
        );
    END LOOP;
END $$;

UPDATE execution_runs
SET stop_requested = 'project'
WHERE stop_requested = 'goal';

ALTER TABLE execution_runs
    ADD CONSTRAINT execution_runs_stop_requested_check
    CHECK (stop_requested IS NULL OR stop_requested IN ('project', 'ticket'));

-- Update `stop_controls.scope` CHECK constraints, partial unique index, and values ('goal' -> 'project').
DROP INDEX IF EXISTS idx_stop_controls_goal;

DO $$
DECLARE
    constraint_record RECORD;
BEGIN
    FOR constraint_record IN
        SELECT conname
        FROM pg_constraint
        WHERE conrelid = 'stop_controls'::regclass
          AND contype = 'c'
          AND pg_get_constraintdef(oid) ILIKE '%goal%'
    LOOP
        EXECUTE format(
            'ALTER TABLE stop_controls DROP CONSTRAINT %I',
            constraint_record.conname
        );
    END LOOP;
END $$;

UPDATE stop_controls
SET scope = 'project'
WHERE scope = 'goal';

ALTER TABLE stop_controls
    ADD CONSTRAINT stop_controls_scope_check
    CHECK (scope IN ('project', 'ticket')),
    ADD CONSTRAINT stop_controls_scope_target_check
    CHECK (
        (scope = 'project' AND project_id IS NOT NULL AND ticket_id IS NULL)
        OR (scope = 'ticket' AND ticket_id IS NOT NULL AND project_id IS NULL)
    );

CREATE UNIQUE INDEX idx_stop_controls_project
    ON stop_controls (project_id)
    WHERE scope = 'project';

-- ---------------------------------------------------------------------------
-- Phase 3: Migrate persisted JSONB filter keys in `saved_views.filters`
-- ---------------------------------------------------------------------------

UPDATE saved_views
SET filters = (
    (filters - 'project_id' - 'goal_id')
    || CASE
           WHEN filters ? 'project_id' THEN jsonb_build_object('product_id', filters -> 'project_id')
           ELSE '{}'::jsonb
       END
    || CASE
           WHEN filters ? 'goal_id' THEN jsonb_build_object('project_id', filters -> 'goal_id')
           ELSE '{}'::jsonb
       END
),
    updated_at = NOW()
WHERE filters ? 'project_id' OR filters ? 'goal_id';
