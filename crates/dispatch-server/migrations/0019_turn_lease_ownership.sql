-- Claims carry a deadline and the owning server's session advisory lock key.
-- Null keys preserve deadline-only leases and legacy unleased running rows.
ALTER TABLE agent_chat_turns
    ADD COLUMN claim_generation BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN leased_until TIMESTAMPTZ,
    ADD COLUMN lease_owner BIGINT,
    ADD COLUMN interrupt_requested_at TIMESTAMPTZ,
    ADD COLUMN interrupt_reason TEXT;
ALTER TABLE agent_comms_turns ADD COLUMN lease_owner BIGINT;
