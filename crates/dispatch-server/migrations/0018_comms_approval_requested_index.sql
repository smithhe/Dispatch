-- Partial index accelerating pending approval counts for comms rooms.
-- All statements are unqualified so isolated test schemas and custom search_path work cleanly.

CREATE INDEX IF NOT EXISTS idx_agent_comms_events_approval_requested
    ON agent_comms_events (org_id, room_id)
    WHERE event_type = 'approval_requested';
