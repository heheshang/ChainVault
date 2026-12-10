// Package store 是 ChainVault 的 PostgreSQL 仓储层（蓝图 T6.1 / T6.2 的落库部分）。
//
// # 这个包最强的约束：游标与数据必须同事务
//
// 索引器的正确性只依赖一件事：
//
//	「transfers / blocks 里已经有多少数据」与「scan_cursor 说到哪了」
//	这两者，要么一起进、要么一起退。
//
// 两种错误顺序各自的后果（蓝图 T6.2 的坑，原文照抄）：
//
//	游标先动 → 数据还没写就崩 → 重启从新游标继续 → 【丢数据】，永远补不回来。
//	先写数据 → 游标没动就崩 → 重启重扫同一段 → 【重复】，靠唯一约束兜住，
//	            但每次重启都要白干一段，而且中间态数据对外可见过。
//
// 所以本包把「写块 + 写转账 + 推进游标」封成【一个方法、一个事务】。
// 调用方（indexer.Scanner）没有任何办法把这三件事拆开做 ——
// 这是把正确性做进结构里，而不是靠调用点自觉（蓝图原则：把教训做进结构）。
//
// # 幂等：重扫必须可重入
//
// 即便同事务，崩溃后重扫一个已部分提交的批次仍然是常态
// （批次内多个事务、或上一次启动提交了半批之后又改了批次边界）。
// 因此所有写入都是幂等的：
//
//	blocks    : ON CONFLICT (number) DO NOTHING
//	transfers : ON CONFLICT (tx_hash, log_index) DO NOTHING
//	cursor    : 只在严格前进时更新（GREATEST 语义 + WHERE 守卫）
//
// 幂等带来的一个副产品值得说清楚：ON CONFLICT DO NOTHING 让「重复」变成
// 无操作而不是报错。这正是崩溃重扫能安全进行的原因 ——
// 否则第二次扫到同一批数据时整个事务会失败、游标永远不会推进，
// 索引器会永久卡死在同一个批次上。
package store

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kiven/chain/vault/internal/chain"
)

// ============================================================
// 连接
// ============================================================

// Store 是 PG 仓储。并发安全（内部是连接池）。
type Store struct {
	pool *pgxpool.Pool

	// afterWrite 是【仅测试用】的事务钩子，在「数据已写入、事务未提交」
	// 这个瞬间被调用。它存在的唯一理由是验证 T6.2 的第三条验收：
	// 中途失败时事务回滚、游标不超前。
	//
	// 生产路径下永远为 nil —— New 不会设置它。
	afterWrite func() error
}

// New 打开连接池。dsn 形如 postgres://user:pass@host:port/db?sslmode=disable。
func New(ctx context.Context, dsn string) (*Store, error) {
	return NewWithPool(ctx, dsn, defaultMaxConns)
}

// defaultMaxConns 是默认池大小。
//
// 取 4 而不是 pgx 默认的 max(4, NumCPU)：索引器是【写入】型负载，
// 且单批次写入串行提交（见 ApplyBatch），池开得再大也只会全部等同一把
// 行锁。想并行提交多个批次时才需要调大（由 Config.MaxConns 控制）。
const defaultMaxConns int32 = 4

// NewWithConfig 用指定的池参数打开连接池。
//
// 池参数单独暴露，是因为索引器的写入并发度与池大小必须匹配：
// 并发度 8 而池只有 2 条连接，多出来的 worker 只是在排队，
// 「可配置并发度」就成了摆设。
func NewWithConfig(ctx context.Context, dsn string, cfg *pgxpool.Config) (*Store, error) {
	if dsn == "" {
		return nil, errors.New("store: database url is required")
	}
	if cfg == nil {
		var err error
		cfg, err = defaultPoolConfig(dsn, 0)
		if err != nil {
			return nil, err
		}
	}
	if cfg.ConnConfig.RuntimeParams == nil {
		cfg.ConnConfig.RuntimeParams = map[string]string{}
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("store: open pool: %w", err)
	}
	s := &Store{pool: pool}
	if err := s.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return s, nil
}

// defaultPoolConfig 用给定 dsn 解析出配置并设默认池大小。
func defaultPoolConfig(dsn string, maxConns int32) (*pgxpool.Config, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("store: parse dsn: %w", err)
	}
	if maxConns <= 0 {
		maxConns = defaultMaxConns
	}
	cfg.MaxConns = maxConns
	cfg.MinConns = 1
	cfg.MaxConnLifetime = time.Hour
	return cfg, nil
}

// NewWithPool 用指定池大小打开连接。
func NewWithPool(ctx context.Context, dsn string, maxConns int32) (*Store, error) {
	cfg, err := defaultPoolConfig(dsn, maxConns)
	if err != nil {
		return nil, err
	}
	return NewWithConfig(ctx, dsn, cfg)
}

// Ping 检查数据库可达。
func (s *Store) Ping(ctx context.Context) error {
	if s == nil || s.pool == nil {
		return errors.New("store: not initialized")
	}
	if err := s.pool.Ping(ctx); err != nil {
		return fmt.Errorf("store: ping: %w", err)
	}
	return nil
}

// Close 释放连接池。
func (s *Store) Close() {
	if s != nil && s.pool != nil {
		s.pool.Close()
	}
}

// Pool 暴露底层连接池（供查询 API / 测试使用）。
func (s *Store) Pool() *pgxpool.Pool {
	if s == nil {
		return nil
	}
	return s.pool
}

// SetAfterWriteHook 安装【仅测试用】的事务钩子。传 nil 卸载。
//
// 钩子返回 error 会让事务回滚（用于注入 DB 错误场景）；
// 钩子里直接 os.Exit / SIGKILL 用于模拟 kill -9 的崩溃场景。
//
// 为什么允许这样一个钩子存在于生产包里：注入「事务中途失败」需要
// 精确控制提交前的瞬间，用真 DB 制造同类故障（杀连接、拉断网络）
// 无法保证恰好落在 INSERT 之后、COMMIT 之前。钩子只有一个，命名与注释
// 都明确标注了测试用途，比提供一个"可配置的失败点"框架代价小得多。
func (s *Store) SetAfterWriteHook(fn func() error) { s.afterWrite = fn }

// ============================================================
// 游标
// ============================================================

// Cursor 是 scan_cursor 表的一行。
type Cursor struct {
	// Shard 是分片标识（单实例部署用默认值 DefaultShard）。
	Shard string
	// ScannedBlock 是【已成功入库】的最高区块高度。
	// 下一个要扫的块是 ScannedBlock + 1。
	//
	// 注意它的含义是「这批数据已经在库里了」而不是「我读到过这个块」——
	// 这个语义差别就是「同事务」的全部价值所在。
	ScannedBlock uint64
	// ConfirmedBlock 是已确认到的块高（T6.3 的双游标，落后 ScannedBlock N 块）。
	ConfirmedBlock uint64
	// UpdatedAt 是最后一次推进时间。
	UpdatedAt time.Time
	// Exists 表示 scan_cursor 里是否已有该 shard 的行。
	// false 时 ScannedBlock 的零值表示「从 StartBlock 起扫」，而不是「已扫到创世块」。
	Exists bool
}

// DefaultShard 是单实例部署时的默认分片名。
const DefaultShard = "default"

// ErrCursorNotInitialized 表示该 shard 还没有游标行。
var ErrCursorNotInitialized = errors.New("store: scan cursor not initialized")

// LoadCursor 读取游标。行不存在时返回 Exists=false 的零值 Cursor 与 nil error。
//
// 为什么不存在不算错误：新库第一次启动时游标一定不存在，
// 这不是异常而是正常起点。真正的异常是「表不存在」（迁移没跑），
// 那会返回 SQL 错误。
func (s *Store) LoadCursor(ctx context.Context, shard string) (Cursor, error) {
	if shard == "" {
		shard = DefaultShard
	}
	const q = `SELECT scanned_block, confirmed_block, updated_at
	           FROM scan_cursor WHERE shard = $1`
	var c Cursor
	c.Shard = shard
	err := s.pool.QueryRow(ctx, q, shard).Scan(&c.ScannedBlock, &c.ConfirmedBlock, &c.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return c, nil
	}
	if err != nil {
		return Cursor{}, fmt.Errorf("store: load cursor %q: %w", shard, err)
	}
	c.Exists = true
	return c, nil
}

// ============================================================
// 批次写入（唯一的事务入口）
// ============================================================

// Batch 是一个批次要落库的全部数据。
type Batch struct {
	// Shard 是游标分片。
	Shard string
	// Blocks 是本批次的区块头，必须按高度升序且连续。
	Blocks []chain.Block
	// Transfers 按区块高度分组的转账。没有转账的块不出现在 map 里。
	Transfers map[uint64][]chain.Transfer
	// ScannedBlock 是本批次写完后的新游标（= 本批次最高块高）。
	ScannedBlock uint64
	// ConfirmedBlock 是新的确认游标（T6.3）。
	//
	// 它是「在 ScannedBlock 这个时刻，多少个块已经有足够深度、不会再被重组」。
	// 必须总是随批次一起写：如果 0 表示「不推进」，那么一个低于已确认值的
	// GREATEST 是安全的；但如果 confirmed_block 从不写入，它就永远停在 0，
	// 双游标等于没有。扫描器每次都会算出一个值（ConfirmedLag=0 时等于
	// ScannedBlock），所以这里的 0 只在「分片刚开始、第一块就是 0」时出现。
	ConfirmedBlock uint64
}

// ErrEmptyBatch 表示批次里没有区块。
var ErrEmptyBatch = errors.New("store: empty batch")

// ApplyBatch 在【一个事务】里写入区块、转账并推进游标。
//
// 这是整个索引器唯一写库的入口。它保证的三件事：
//
//  1. 原子性：任何一步失败，三者全部回滚，游标停在上一批。
//  2. 单调性：游标只会前进，不会被一个迟到的批次拉回去（WHERE 守卫）。
//  3. 幂等性：重复写同一批数据不报错、不产生重复行。
//
// 返回的错误一定是原始的写入错误（包一层上下文），便于上层判定
// 「这批永远写不进去（数据非法）」还是「稍后重试（连接抖动）」。
func (s *Store) ApplyBatch(ctx context.Context, b Batch) error {
	if len(b.Blocks) == 0 {
		return ErrEmptyBatch
	}
	shard := b.Shard
	if shard == "" {
		shard = DefaultShard
	}
	// 游标必须指向本批次的最高块，否则"数据进了库但游标没走"，
	// 下一批会重扫同一段 —— 不丢，但会退化成无限重扫。
	if last := b.Blocks[len(b.Blocks)-1].Number; b.ScannedBlock != last {
		return fmt.Errorf("store: scanned_block %d must equal highest block %d", b.ScannedBlock, last)
	}

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("store: begin tx: %w", err)
	}
	// Rollback 在 Commit 成功之后是空操作，所以这句必定安全。
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	if err := insertBlocks(ctx, tx, b.Blocks); err != nil {
		return err
	}
	if err := insertTransfers(ctx, tx, b.Transfers); err != nil {
		return err
	}

	if s.afterWrite != nil {
		if err := s.afterWrite(); err != nil {
			return fmt.Errorf("store: injected failure after write: %w", err)
		}
	}

	if err := advanceCursor(ctx, tx, shard, b.ScannedBlock, b.ConfirmedBlock); err != nil {
		return err
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("store: commit batch: %w", err)
	}
	return nil
}

// insertBlocks 用一条多行 INSERT 写区块（幂等：同高度不覆盖）。
func insertBlocks(ctx context.Context, tx pgx.Tx, blocks []chain.Block) error {
	numbers := make([]int64, 0, len(blocks))
	hashes := make([]string, 0, len(blocks))
	parents := make([]string, 0, len(blocks))
	times := make([]time.Time, 0, len(blocks))
	for _, blk := range blocks {
		numbers = append(numbers, int64(blk.Number))
		hashes = append(hashes, string(blk.Hash))
		parents = append(parents, string(blk.ParentHash))
		times = append(times, blk.Time)
	}

	const q = `INSERT INTO blocks (number, hash, parent_hash, ts)
	           SELECT * FROM unnest($1::bigint[], $2::text[], $3::text[], $4::timestamptz[])
	           ON CONFLICT (number) DO NOTHING`
	if _, err := tx.Exec(ctx, q, numbers, hashes, parents, times); err != nil {
		return fmt.Errorf("store: insert blocks [%d..%d]: %w",
			blocks[0].Number, blocks[len(blocks)-1].Number, err)
	}
	return nil
}

// insertTransfers 用一条多行 INSERT 写转账（幂等：(tx_hash, log_index) 唯一）。
//
// 金额走 numeric(78,0)：必须用【十进制字符串】传参，不能传 float64 ——
// 1e18 用 float64 存就已经丢精度了（蓝图 T6.1 的坑）。
func insertTransfers(ctx context.Context, tx pgx.Tx, byBlock map[uint64][]chain.Transfer) error {
	if len(byBlock) == 0 {
		return nil
	}
	var (
		txHashes []string
		logIdxs  []int32
		blocks   []int64
		froms    []string
		tos      []string
		tokens   []string
		values   []string
	)
	for blockNum, list := range byBlock {
		for _, t := range list {
			txHashes = append(txHashes, string(chain.Hash(t.TxHash).Normalized()))
			logIdxs = append(logIdxs, int32(t.LogIndex))
			blocks = append(blocks, int64(blockNum))
			froms = append(froms, t.From.Normalized().String())
			tos = append(tos, t.To.Normalized().String())
			tokens = append(tokens, t.Token.Normalized().String())
			values = append(values, amountString(t.Amount))
		}
	}

	const q = `INSERT INTO transfers
	             (tx_hash, log_index, block_number, from_addr, to_addr, token, value, ts)
	           SELECT u.tx_hash, u.log_index, u.block_number,
	                  u.from_addr, u.to_addr, u.token, u.value::numeric, b.ts
	           FROM unnest($1::text[], $2::int[], $3::bigint[], $4::text[],
	                       $5::text[], $6::text[], $7::text[])
	                AS u(tx_hash, log_index, block_number, from_addr, to_addr, token, value)
	           JOIN blocks b ON b.number = u.block_number
	           ON CONFLICT (tx_hash, log_index) DO NOTHING`
	if _, err := tx.Exec(ctx, q, txHashes, logIdxs, blocks, froms, tos, tokens, values); err != nil {
		return fmt.Errorf("store: insert %d transfers: %w", len(txHashes), err)
	}
	return nil
}

// advanceCursor 推进游标（严格单调）。
//
// WHERE 守卫是必要的：并发提交的多个批次可能乱序到达
// （先扫到 100 的批次提交成功，再到的 50 的批次提交）。
// 没有守卫的话游标会被拉回 50，下一轮从 51 重扫 —— 不丢数据，
// 但会无限重复扫已经完成的区间。
func advanceCursor(ctx context.Context, tx pgx.Tx, shard string, scanned, confirmed uint64) error {
	const q = `INSERT INTO scan_cursor (shard, scanned_block, confirmed_block)
	           VALUES ($1, $2, $3)
	           ON CONFLICT (shard) DO UPDATE
	             SET scanned_block = GREATEST(scan_cursor.scanned_block, EXCLUDED.scanned_block),
	                 confirmed_block = GREATEST(scan_cursor.confirmed_block, EXCLUDED.confirmed_block),
	                 updated_at = now()
	           WHERE scan_cursor.scanned_block < EXCLUDED.scanned_block
	              OR scan_cursor.confirmed_block < EXCLUDED.confirmed_block`
	if _, err := tx.Exec(ctx, q, shard, int64(scanned), int64(confirmed)); err != nil {
		return fmt.Errorf("store: advance cursor %q to %d: %w", shard, scanned, err)
	}
	return nil
}

// amountString 把最小单位整数转成 numeric 可接受的十进制字符串。
//
// nil 金额按 0 处理：金额缺失不该让整批写入失败（那是数据源的问题，
// 已经被解码层拦过一次了），但也不能变成 SQL NULL ——
// value 列是 NOT NULL，NULL 会让事务整体回滚，整批卡死。
func amountString(v *big.Int) string {
	if v == nil {
		return "0"
	}
	return v.String()
}

// ============================================================
// 读侧（测试与查询 API 用）
// ============================================================

// CountTransfers 返回 transfers 表总行数。
func (s *Store) CountTransfers(ctx context.Context) (int64, error) {
	var n int64
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM transfers`).Scan(&n); err != nil {
		return 0, fmt.Errorf("store: count transfers: %w", err)
	}
	return n, nil
}

// CountBlocks 返回 blocks 表总行数。
func (s *Store) CountBlocks(ctx context.Context) (int64, error) {
	var n int64
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM blocks`).Scan(&n); err != nil {
		return 0, fmt.Errorf("store: count blocks: %w", err)
	}
	return n, nil
}

// HasBlock 报告 blocks 表里是否存在指定高度的区块。
//
// 用途只有一个：启动自检。游标说「已扫到 N」，那么 blocks 里必须有第 N 块 ——
// 没有就说明数据被单独清过（TRUNCATE blocks 但留下 scan_cursor），
// 此时继续扫会从 N+1 开始，0..N 的数据永远补不回来，而且没有任何报错。
func (s *Store) HasBlock(ctx context.Context, number uint64) (bool, error) {
	var ok bool
	const q = `SELECT EXISTS (SELECT 1 FROM blocks WHERE number = $1)`
	if err := s.pool.QueryRow(ctx, q, int64(number)).Scan(&ok); err != nil {
		return false, fmt.Errorf("store: has block %d: %w", number, err)
	}
	return ok, nil
}

// BlockHash 返回库里某高度区块的哈希。第二个返回值为 false 表示没有该行。
//
// 用途是重组检测（T6.3）：链上同高度的哈希与库里的不一致，
// 就说明我们扫过的那条链已经不是当前这条链了。
// 返回 (hash, false, nil) 而不是错误，是因为「没有这一行」在回溯分叉点时
// 是正常的边界情况（数据从 StartBlock 开始，StartBlock-1 本来就没有行）。
func (s *Store) BlockHash(ctx context.Context, number uint64) (chain.Hash, bool, error) {
	var h string
	const q = `SELECT hash FROM blocks WHERE number = $1`
	err := s.pool.QueryRow(ctx, q, int64(number)).Scan(&h)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("store: block hash %d: %w", number, err)
	}
	return chain.Hash(h), true, nil
}

// RollbackResult 是一次回滚的可观测结果（日志与测试用）。
type RollbackResult struct {
	// Blocks 是被删除的 blocks 行数（= 被孤立掉的区块数）。
	Blocks int64
	// Transfers 是被删除的 transfers 行数。
	Transfers int64
	// Scanned / Confirmed 是回滚后的游标值。
	Scanned   uint64
	Confirmed uint64
}

// RollbackTo 在【一个事务】里删掉 forkPoint 之上的所有数据并把游标退回去（T6.3）。
//
// # 为什么删到分叉点而不是「重扫时覆盖」
//
// 重组后，分叉点之上的旧块与旧孤块上的转账都是【错的】：
// 旧块可能永远不会再出现在链上，旧转账可能属于一笔被替换掉的交易。
// 若不删，重扫只能靠 ON CONFLICT DO NOTHING 覆盖同高度同哈希的行，
// 而孤块上的转账（交易哈希不同）会作为幽灵数据永久留下。
//
// # 为什么 blocks 用 number > forkPoint 而不是逐个删孤块
//
// 链是线性的：共同祖先之下都有效，之上全都是孤块。所以
// `DELETE FROM blocks WHERE number > forkPoint` 恰好等于「删孤块、留祖先」，
// 不需要也不应该逐个判断哪一行才是孤块。
//
// # 深度上限由调用方负责
//
// 本方法不检查 forkPoint 有多远：调用方（indexer.Scanner）已经用
// MaxRollbackDepth 确认过这次回滚是合理的。把上限放在调用方，
// 是因为「多深算异常」是策略，而「怎么删」是存储实现。
func (s *Store) RollbackTo(ctx context.Context, shard string, forkPoint uint64) (RollbackResult, error) {
	if shard == "" {
		shard = DefaultShard
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return RollbackResult{}, fmt.Errorf("store: begin rollback tx: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	var res RollbackResult

	// 先删子表再删父表：transfers.block_number 有指向 blocks 的外键。
	tag, err := tx.Exec(ctx, `DELETE FROM transfers WHERE block_number > $1`, int64(forkPoint))
	if err != nil {
		return RollbackResult{}, fmt.Errorf("store: rollback transfers above %d: %w", forkPoint, err)
	}
	res.Transfers = tag.RowsAffected()

	tag, err = tx.Exec(ctx, `DELETE FROM blocks WHERE number > $1`, int64(forkPoint))
	if err != nil {
		return RollbackResult{}, fmt.Errorf("store: rollback blocks above %d: %w", forkPoint, err)
	}
	res.Blocks = tag.RowsAffected()

	// 游标回退：LEAST 而不是直接赋值，避免 confirmed_block 已经被更低的批次
	// 拉到比 forkPoint 更小时反被抬高。行一定存在（调用方只在游标存在时回滚），
	// 但仍用 UPDATE 而不是 upsert：不存在就报错，比凭空建一行更诚实。
	const q = `UPDATE scan_cursor
	           SET scanned_block = LEAST(scanned_block, $2),
	               confirmed_block = LEAST(confirmed_block, $2),
	               updated_at = now()
	           WHERE shard = $1
	           RETURNING scanned_block, confirmed_block`
	var scanned, confirmed int64
	if err := tx.QueryRow(ctx, q, shard, int64(forkPoint)).Scan(&scanned, &confirmed); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return RollbackResult{}, fmt.Errorf("%w: shard %q", ErrCursorNotInitialized, shard)
		}
		return RollbackResult{}, fmt.Errorf("store: rollback cursor %q to %d: %w", shard, forkPoint, err)
	}
	res.Scanned = uint64(scanned)
	res.Confirmed = uint64(confirmed)

	if err := tx.Commit(ctx); err != nil {
		return RollbackResult{}, fmt.Errorf("store: commit rollback: %w", err)
	}
	return res, nil
}

// DuplicateKeyCount 返回 transfers 里按主键分组后出现多次的组数。
//
// 正常情况下恒为 0（主键约束保证）。它是「count(*) 与唯一约束一致」
// 这条验收的直接测量方式：主键存在不代表没人绕过它（比如某次写入
// 关掉了约束），所以显式测一次。
func (s *Store) DuplicateKeyCount(ctx context.Context) (int64, error) {
	const q = `SELECT count(*) FROM (
	             SELECT tx_hash, log_index FROM transfers
	             GROUP BY tx_hash, log_index HAVING count(*) > 1
	           ) d`
	var n int64
	if err := s.pool.QueryRow(ctx, q).Scan(&n); err != nil {
		return 0, fmt.Errorf("store: duplicate key count: %w", err)
	}
	return n, nil
}

// TruncateAll 清空索引相关表（仅测试/本地重置使用）。
func (s *Store) TruncateAll(ctx context.Context) error {
	_, err := s.pool.Exec(ctx,
		`TRUNCATE transfers, blocks, scan_cursor RESTART IDENTITY`)
	if err != nil {
		return fmt.Errorf("store: truncate: %w", err)
	}
	return nil
}
