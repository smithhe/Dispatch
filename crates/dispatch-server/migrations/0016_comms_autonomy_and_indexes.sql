-- Comms room approval-gated autonomy turn-lease renewal and event lookup index.
-- All statements are unqualified so isolated test schemas and custom search_path work cleanly.

ALTER TABLE agent_comms_turns
    ADD COLUMN IF NOT EXISTS leased_until TIMESTAMPTZ;

CREATE INDEX IF NOT EXISTS idx_agent_comms_events_org_room_turn_type
    ON agent_comms_events (org_id, room_id, turn_id, event_type)
    WHERE turn_id IS NOT NULL;
