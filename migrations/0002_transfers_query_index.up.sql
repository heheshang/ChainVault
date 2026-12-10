-- 0002_transfers_query_index.up.sql
-- T6.4 查询 API 的索引。
--
-- # 为什么必须是 keyset 索引，而不是只靠主键
--
-- 查询 API 的分页形态是「按时间倒序，从上一页最后一行之后继续」：
--
--     WHERE (ts, tx_hash, log_index) < ($1, $2, $3)
--     ORDER BY ts DESC, tx_hash DESC, log_index DESC
--     LIMIT $4
--
-- 这个 WHERE 是一个行值比较，只有当索引的列顺序与 ORDER BY 完全一致时，
-- PostgreSQL 才能把它变成一次 index range scan + 顺序读取（不回表排序）。
-- 没有这个索引时，即使每页只要 50 行，也要先把全部候选行取出并排序。
--
-- # 为什么带 tx_hash / log_index 这两个看起来"多余"的列
--
-- ts 不唯一（同一个区块里的所有转账时间戳相同）。只按 ts 分页会丢行：
-- 下一页的条件是 ts < 上一页最后的 ts，同一时间戳里排在后面的行永远查不到。
-- 把主键拼进排序键，整条排序就是全序的，游标才可能"不重不漏"。
--
-- # 地址过滤的两个索引
--
-- address 参数语义是 from_addr = $x OR to_addr = $x，规划器可以用
-- BitmapOr 合并两个索引。索引里同样带排序键，是为了在地址过滤之后
-- 仍然能顺序取出前 N 行（否则要排序全部匹配行）。
CREATE INDEX IF NOT EXISTS idx_transfers_ts_keyset
    ON transfers (ts DESC, tx_hash DESC, log_index DESC);

CREATE INDEX IF NOT EXISTS idx_transfers_from_ts_keyset
    ON transfers (from_addr, ts DESC, tx_hash DESC, log_index DESC);

CREATE INDEX IF NOT EXISTS idx_transfers_to_ts_keyset
    ON transfers (to_addr, ts DESC, tx_hash DESC, log_index DESC);

-- 区块区间过滤（from/to 参数）用 block_number，再按时间倒序取前 N 行。
CREATE INDEX IF NOT EXISTS idx_transfers_block_ts_keyset
    ON transfers (block_number, ts DESC, tx_hash DESC, log_index DESC);
