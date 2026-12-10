-- 0003_risk_events: 风控留痕（蓝图 T7.3）
--
-- 追加写：应用只 INSERT；review_state / review_note / reviewed_at
-- 由人工复核流程单独更新，原始判定字段永不被改写。
CREATE TABLE IF NOT EXISTS risk_events (
    id BIGSERIAL PRIMARY KEY,
    request_id TEXT NOT NULL UNIQUE,
    account TEXT NOT NULL,
    to_addr TEXT NOT NULL,
    asset TEXT NOT NULL DEFAULT '',
    amount NUMERIC(78, 0) NOT NULL,
    allow BOOLEAN NOT NULL,
    hit_rule TEXT NOT NULL DEFAULT '',
    reason TEXT NOT NULL DEFAULT '',
    -- 原始请求快照：事后回答"当时参数是多少"，字段扩展不需要改表。
    params JSONB NOT NULL DEFAULT '{}'::jsonb,
    -- 人工复核
    review_state TEXT NOT NULL DEFAULT 'pending'
        CHECK (review_state IN ('pending', 'approved', 'rejected')),
    review_note TEXT NOT NULL DEFAULT '',
    reviewed_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- 复核队列：只扫 pending。
CREATE INDEX IF NOT EXISTS idx_risk_events_pending
    ON risk_events (created_at)
    WHERE review_state = 'pending';
-- 按账户查历史（排查某账户为什么被拦）。
CREATE INDEX IF NOT EXISTS idx_risk_events_account ON risk_events (account, created_at DESC);
-- 按规则统计命中率（调阈值用）。
CREATE INDEX IF NOT EXISTS idx_risk_events_rule ON risk_events (hit_rule, created_at DESC);

-- 追加写约束：应用账号只能 INSERT 与更新复核列。
-- 用触发器比 GRANT 更可移植（本地开发库与生产库的账号名不同）。
CREATE OR REPLACE FUNCTION risk_events_no_rewrite() RETURNS trigger AS $$
BEGIN
    IF (NEW.request_id, NEW.account, NEW.to_addr, NEW.asset, NEW.amount,
        NEW.allow, NEW.hit_rule, NEW.reason, NEW.params, NEW.created_at)
       IS DISTINCT FROM
       (OLD.request_id, OLD.account, OLD.to_addr, OLD.asset, OLD.amount,
        OLD.allow, OLD.hit_rule, OLD.reason, OLD.params, OLD.created_at) THEN
        RAISE EXCEPTION 'risk_events is append-only: % cannot be rewritten', OLD.request_id;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_risk_events_no_rewrite ON risk_events;
CREATE TRIGGER trg_risk_events_no_rewrite
    BEFORE UPDATE ON risk_events
    FOR EACH ROW EXECUTE FUNCTION risk_events_no_rewrite();
