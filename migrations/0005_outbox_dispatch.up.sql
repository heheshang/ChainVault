-- 0005_outbox_dispatch: Transactional Outbox 派发器（蓝图 T8.3）
--
-- 0001 的 outbox 只有 (aggregate_id, payload, status)，派发需要更多：
--   可空 aggregate_id（一条聚合可有多条事件）
--   重试计数、下次重试时间、租约（防止两个 worker 同时发）
--   attempt 记录（排查「为什么这条发了 5 次」）
ALTER TABLE outbox ALTER COLUMN aggregate_id DROP NOT NULL;
-- 0001 的 UNIQUE(aggregate_id) 与「一聚合多事件」矛盾，换成幂等键唯一。
ALTER TABLE outbox DROP CONSTRAINT IF EXISTS outbox_aggregate_id_key;

ALTER TABLE outbox ADD COLUMN IF NOT EXISTS idempotency_key TEXT;
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS kind TEXT NOT NULL DEFAULT '';
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS attempts INT NOT NULL DEFAULT 0;
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now();
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS locked_until TIMESTAMPTZ;
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS locked_by TEXT;
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS last_error TEXT NOT NULL DEFAULT '';
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS sent_at TIMESTAMPTZ;

-- 幂等键唯一：同一事件绝不入队两次。
CREATE UNIQUE INDEX IF NOT EXISTS idx_outbox_idempotency
    ON outbox (idempotency_key) WHERE idempotency_key IS NOT NULL;

-- 派发器的主查询：待发送且到了重试时间。
CREATE INDEX IF NOT EXISTS idx_outbox_dispatch
    ON outbox (next_attempt_at, id)
    WHERE status = 'pending';

-- 死信：超过最大重试次数的行改为 'dead'，用这个索引找。
CREATE INDEX IF NOT EXISTS idx_outbox_dead ON outbox (created_at) WHERE status = 'dead';
