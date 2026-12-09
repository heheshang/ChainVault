-- 0001_init.sql
-- ChainVault 初始 schema
CREATE TABLE IF NOT EXISTS blocks (
    number BIGINT PRIMARY KEY,
    hash TEXT NOT NULL,
    parent_hash TEXT NOT NULL,
    ts TIMESTAMPTZ NOT NULL
);
CREATE TABLE IF NOT EXISTS transfers (
    tx_hash TEXT NOT NULL,
    log_index INTEGER NOT NULL,
    block_number BIGINT NOT NULL REFERENCES blocks(number),
    from_addr TEXT NOT NULL,
    to_addr TEXT NOT NULL,
    token TEXT NOT NULL,
    value NUMERIC(78, 0) NOT NULL,
    ts TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (tx_hash, log_index)
);
CREATE INDEX IF NOT EXISTS idx_transfers_from_ts ON transfers (from_addr, ts);
CREATE INDEX IF NOT EXISTS idx_transfers_to_ts ON transfers (to_addr, ts);
CREATE INDEX IF NOT EXISTS idx_transfers_block_number ON transfers (block_number);
CREATE TABLE IF NOT EXISTS scan_cursor (
    shard TEXT PRIMARY KEY,
    scanned_block BIGINT NOT NULL,
    confirmed_block BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS outbox (
    id BIGSERIAL PRIMARY KEY,
    aggregate_id TEXT NOT NULL,
    payload JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (aggregate_id)
);
CREATE TABLE IF NOT EXISTS alerts (
    id BIGSERIAL PRIMARY KEY,
    dedup_key TEXT NOT NULL UNIQUE,
    address TEXT NOT NULL,
    tx_hash TEXT NOT NULL,
    amount NUMERIC(78, 0) NOT NULL,
    state TEXT NOT NULL DEFAULT 'open',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- rollback (down)
-- DROP TABLE IF EXISTS alerts;
-- DROP TABLE IF EXISTS outbox;
-- DROP TABLE IF EXISTS scan_cursor;
-- DROP TABLE IF EXISTS transfers;
-- DROP TABLE IF EXISTS blocks;