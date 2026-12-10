-- Persist explicit review dismissals/revocations on review_records so dismissed
-- approvals revoke standing and dismissed change requests unblock merges.
ALTER TABLE review_records
    ADD COLUMN dismissed BOOLEAN NOT NULL DEFAULT FALSE;
