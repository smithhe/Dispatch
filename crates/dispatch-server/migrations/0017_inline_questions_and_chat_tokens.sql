-- Inline structured agent questions (`ask_question`), server-side `/chat` turn
-- worker token scope binding, and originating `/chat` return bridge storage.
-- All statements are unqualified so isolated test schemas and custom search_path work cleanly.

ALTER TABLE worker_tokens ADD COLUMN chat_session_id TEXT;
ALTER TABLE worker_tokens ADD COLUMN chat_turn_id TEXT;

ALTER TABLE worker_tokens
    ADD CONSTRAINT chk_worker_tokens_chat_pair
    CHECK ((chat_session_id IS NULL) = (chat_turn_id IS NULL));

ALTER TABLE worker_tokens
    ADD CONSTRAINT chk_worker_tokens_single_scope
    CHECK (NOT (comms_room_id IS NOT NULL AND chat_session_id IS NOT NULL));

CREATE TABLE agent_questions (
    id TEXT PRIMARY KEY,
    org_id TEXT NOT NULL,
    source_kind TEXT NOT NULL CHECK (source_kind IN ('chat', 'comms')),
    chat_session_id TEXT,
    comms_room_id TEXT,
    comms_room_title TEXT,
    turn_id TEXT,
    escalation_card_id TEXT,
    asked_by_agent_id TEXT NOT NULL,
    asked_by_agent_name TEXT NOT NULL,
    title TEXT NOT NULL,
    context TEXT,
    questions_json JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'answered', 'dismissed')),
    answers_json JSONB,
    answer_note TEXT,
    answered_by_user_id TEXT,
    answered_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_agent_questions_source_target CHECK (
        (source_kind = 'chat' AND chat_session_id IS NOT NULL AND comms_room_id IS NULL)
        OR (source_kind = 'comms' AND comms_room_id IS NOT NULL AND chat_session_id IS NULL)
    )
);

CREATE INDEX idx_agent_questions_org_status
    ON agent_questions (org_id, status, created_at DESC);

CREATE INDEX idx_agent_questions_chat
    ON agent_questions (org_id, chat_session_id, created_at DESC)
    WHERE chat_session_id IS NOT NULL;

CREATE INDEX idx_agent_questions_comms
    ON agent_questions (org_id, comms_room_id, created_at DESC)
    WHERE comms_room_id IS NOT NULL;

CREATE UNIQUE INDEX idx_agent_questions_escalation_card
    ON agent_questions (org_id, escalation_card_id)
    WHERE escalation_card_id IS NOT NULL;
