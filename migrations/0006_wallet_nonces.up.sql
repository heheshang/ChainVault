-- 0006_wallet_nonces: 出金 nonce 的本地持久化（蓝图 T5.3 nonce 分配器）
--
-- nonce 分配器用 localNonce = max(chainPending, localUsed) 自愈：
-- 本地已用 nonce 必须跨重启保存，否则重启后会重发同一个 nonce
-- （表现为 'replacement transaction underpriced' 或一笔被覆盖）。
CREATE TABLE IF NOT EXISTS wallet_nonces (
    address    TEXT PRIMARY KEY,
    nonce      BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
