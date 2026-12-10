-- 0004_alert_state: 告警状态机持久化（蓝图 T8.2）
--
-- 状态迁移用条件更新（乐观锁），事件表保留完整迁移历史。
ALTER TABLE alerts ADD COLUMN IF NOT EXISTS dedup_key_kind TEXT NOT NULL DEFAULT '';
ALTER TABLE alerts ADD COLUMN IF NOT EXISTS state_updated_at TIMESTAMPTZ NOT NULL DEFAULT now();

-- 迁移历史：append-only，一次迁移一行。
CREATE TABLE IF NOT EXISTS alert_events (
    id BIGSERIAL PRIMARY KEY,
    dedup_key TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('transition', 'retract')),
    from_state TEXT NOT NULL,
    to_state TEXT NOT NULL,
    note TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_alert_events_key ON alert_events (dedup_key, id);
-- 撤回事件需要在投递侧被单独捡起。
CREATE INDEX IF NOT EXISTS idx_alert_events_retract ON alert_events (created_at) WHERE kind = 'retract';

-- alerts.state 的状态集合（已有行默认 open，映射到 DETECTED 由应用层处理）。
CREATE INDEX IF NOT EXISTS idx_alerts_state ON alerts (state, state_updated_at);
