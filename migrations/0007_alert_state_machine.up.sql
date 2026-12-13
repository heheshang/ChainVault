-- 0007_alert_state_machine: 告警状态机接线（block_number / block_hash / 状态归一）
--
-- 0004 建了 alert_events 与 state_updated_at，但缺两样运行必需的东西：
--   1. alerts.block_number —— 确认数 = head - block_number + 1，没有它无法推进；
--   2. 状态取值归一 —— 0001 的默认值是 'open'，与应用的状态机枚举不一致。
ALTER TABLE alerts ADD COLUMN IF NOT EXISTS block_number BIGINT NOT NULL DEFAULT 0;

-- block_hash 是重组判据：只比高度会把「同高度的不同块」当成还在主链上，
-- 于是孤块上的告警会被永远确认为有效。
ALTER TABLE alerts ADD COLUMN IF NOT EXISTS block_hash TEXT NOT NULL DEFAULT '';

-- 0001 的默认 'open' 不属于状态机（DETECTED/CONFIRMING/...）。
-- 历史行视为「已检测但未推进」，由对账修正。
UPDATE alerts SET state = 'DETECTED' WHERE state = 'open';
ALTER TABLE alerts ALTER COLUMN state SET DEFAULT 'DETECTED';

-- 确认推进的主查询：按状态 + 区块高度筛出待确认的告警。
CREATE INDEX IF NOT EXISTS idx_alerts_confirming
    ON alerts (block_number) WHERE state IN ('CONFIRMING', 'CONFIRMED');
