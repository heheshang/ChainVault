-- 0007 down: 撤销告警状态机的列与索引。
DROP INDEX IF EXISTS idx_alerts_confirming;
ALTER TABLE alerts ALTER COLUMN state SET DEFAULT 'open';
ALTER TABLE alerts DROP COLUMN IF EXISTS block_hash;
ALTER TABLE alerts DROP COLUMN IF EXISTS block_number;
