-- Drop legacy Hermes runtime support and standardize on the three execution runtimes
-- (`codex`, `cursor_cloud`, `antigravity`).
-- All statements are unqualified so isolated test schemas and custom search_path work cleanly.

DO $$
DECLARE
    constraint_record RECORD;
BEGIN
    FOR constraint_record IN
        SELECT conname
        FROM pg_constraint
        WHERE conrelid = 'agents'::regclass
          AND contype = 'c'
          AND pg_get_constraintdef(oid) ILIKE '%hermes%'
    LOOP
        EXECUTE format(
            'ALTER TABLE agents DROP CONSTRAINT %I',
            constraint_record.conname
        );
    END LOOP;
END $$;

ALTER TABLE agents
    ADD CONSTRAINT agents_runtime_kind_check
    CHECK (runtime_kind IN ('codex', 'cursor_cloud', 'antigravity'));

-- Shared-host execution serialization was specific to the removed runtime; multiple agents
-- pinned to the same optional host_id may now execute concurrently.
DROP INDEX IF EXISTS idx_execution_runs_active_host;
