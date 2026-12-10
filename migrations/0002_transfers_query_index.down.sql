-- 0002_transfers_query_index.down.sql
DROP INDEX IF EXISTS idx_transfers_block_ts_keyset;
DROP INDEX IF EXISTS idx_transfers_to_ts_keyset;
DROP INDEX IF EXISTS idx_transfers_from_ts_keyset;
DROP INDEX IF EXISTS idx_transfers_ts_keyset;
