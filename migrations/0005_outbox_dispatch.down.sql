-- rollback for 0005_outbox_dispatch
DROP INDEX IF EXISTS idx_outbox_dead;
DROP INDEX IF EXISTS idx_outbox_dispatch;
DROP INDEX IF EXISTS idx_outbox_idempotency;
ALTER TABLE outbox DROP COLUMN IF EXISTS sent_at;
ALTER TABLE outbox DROP COLUMN IF EXISTS last_error;
ALTER TABLE outbox DROP COLUMN IF EXISTS locked_by;
ALTER TABLE outbox DROP COLUMN IF EXISTS locked_until;
ALTER TABLE outbox DROP COLUMN IF EXISTS next_attempt_at;
ALTER TABLE outbox DROP COLUMN IF EXISTS attempts;
ALTER TABLE outbox DROP COLUMN IF EXISTS kind;
ALTER TABLE outbox DROP COLUMN IF EXISTS idempotency_key;
ALTER TABLE outbox ADD CONSTRAINT outbox_aggregate_id_key UNIQUE (aggregate_id);
ALTER TABLE outbox ALTER COLUMN aggregate_id SET NOT NULL;
