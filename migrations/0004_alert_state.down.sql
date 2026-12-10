-- rollback for 0004_alert_state
DROP INDEX IF EXISTS idx_alerts_state;
DROP TABLE IF EXISTS alert_events;
ALTER TABLE alerts DROP COLUMN IF EXISTS state_updated_at;
ALTER TABLE alerts DROP COLUMN IF EXISTS dedup_key_kind;
