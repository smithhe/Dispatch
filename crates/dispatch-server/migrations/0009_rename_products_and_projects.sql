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

-- Rename all primary, unique, foreign-key, and check constraints whose names reference
-- former `project_*` tables or `project_id` columns to `product_*` / `product_id` FIRST
-- so Phase 2 (`goal` -> `project`) has zero intermediate name collisions.
DO $$
DECLARE
    constraint_record RECORD;
    new_name TEXT;
BEGIN
    FOR constraint_record IN
        SELECT cls.relname, c.conname
        FROM pg_constraint c
        JOIN pg_class cls ON cls.oid = c.conrelid
        WHERE c.conrelid IN (
            'product_policies'::regclass,
            'product_policy_environments'::regclass,
            'goals'::regclass,
            'goal_scopes'::regclass,
            'goal_scope_environments'::regclass,
            'routines'::regclass,
            'tickets'::regclass,
            'subtask_scopes'::regclass,
            'execution_runs'::regclass,
            'stop_controls'::regclass,
            'decision_cards'::regclass,
            'pending_questions'::regclass,
            'artifact_references'::regclass
        )
          AND c.contype IN ('p', 'u', 'f', 'c')
          AND c.conname LIKE '%project%'
        ORDER BY cls.relname, c.conname
    LOOP
        new_name := replace(constraint_record.conname, 'project', 'product');
        EXECUTE format(
            'ALTER TABLE %I RENAME CONSTRAINT %I TO %I',
            constraint_record.relname,
            constraint_record.conname,
            new_name
        );
    END LOOP;
END $$;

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

-- Rename all primary, unique, foreign-key, and check constraints whose names reference
-- former `goal*` tables or `goal_id` columns to `project*` / `project_id`.
DO $$
DECLARE
    constraint_record RECORD;
    new_name TEXT;
BEGIN
    FOR constraint_record IN
        SELECT cls.relname, c.conname
        FROM pg_constraint c
        JOIN pg_class cls ON cls.oid = c.conrelid
        WHERE c.conrelid IN (
            'product_policies'::regclass,
            'product_policy_environments'::regclass,
            'projects'::regclass,
            'project_scopes'::regclass,
            'project_scope_environments'::regclass,
            'routines'::regclass,
            'tickets'::regclass,
            'subtask_scopes'::regclass,
            'execution_runs'::regclass,
            'stop_controls'::regclass,
            'decision_cards'::regclass,
            'pending_questions'::regclass,
            'artifact_references'::regclass
        )
          AND c.contype IN ('p', 'u', 'f', 'c')
          AND c.conname LIKE '%goal%'
        ORDER BY cls.relname, c.conname
    LOOP
        new_name := replace(constraint_record.conname, 'goal', 'project');
        IF octet_length(new_name) > 63 THEN
            new_name := replace(new_name, '_id_', '_');
        END IF;
        EXECUTE format(
            'ALTER TABLE %I RENAME CONSTRAINT %I TO %I',
            constraint_record.relname,
            constraint_record.conname,
            new_name
        );
    END LOOP;
END $$;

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
