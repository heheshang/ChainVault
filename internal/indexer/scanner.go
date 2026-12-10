// Package indexer 实现区块扫描器与游标推进（蓝图 T6.2）。
//
// # 它在系统里的位置
//
//	节点 (eth_getLogs / eth_getBlockByNumber)
//	        ↑  Source 接口
//	indexer.Scanner ── 分批、并发、解析、定位
//	        ↓  CursorStore 接口
//	PostgreSQL（blocks / transfers / scan_cursor，同一事务）
//
// 本包不 import go-ethereum，也不 import pgx：
// 两边都由窄接口（source.go / 下方 CursorStore）隔开。
// 这样测试可以在内存里跑，正确性不依赖「有没有起节点和数据库」。
//
// # 正确性的唯一支点：一个批次 = 一个事务
//
// 扫描循环的形状是刻意设计过的：
//
//	cursor := LoadCursor()            // 权威起点只从数据库来
//	for {
//	     fetch(next ... end)           // 只读节点，可并发、可重试
//	     ApplyBatch(blocks, transfers, end)  // 数据 + 游标，同一事务
//	     next = end + 1
//	}
//
// 关键点是循环里【没有任何地方单独写游标】。游标只在 ApplyBatch 内部、
// 与数据同一个事务里被推进。所以：
//
//	· 进程在 fetch 阶段被 kill -9 → 没有提交任何东西 → 重启后从同一 end 之前开始，
//	  重扫的区间没有写入过任何数据，也不会有任何重复。
//	· 进程在 ApplyBatch 中途被 kill -9 → PG 回滚这个事务 → 游标和数据一起消失 →
//	  重启后从同一批次重扫，重扫写入靠 ON CONFLICT 幂等。
//	· 进程在 COMMIT 返回后被 kill -9 → 数据和游标都已落盘，重启后从下一批开始，
//	  这一批不会被重扫。
//
// 三种崩溃时刻的结论都是「不丢不重」。这不是靠重试逻辑兜出来的，
// 而是靠「没有中间态」这个结构性质。
//
// # 为什么 fetch 全都放在事务之外
//
// 把 eth_getLogs 放进事务里，等于让一条数据库事务持有一个网络往返的时间。
// 1000 块的批次在网络抖动时可能就是几十秒 —— 这段时间里：
//
//	· 连接池被占住（并发度直接变成 1）；
//	· 长事务让 autovacuum 无法回收旧版本，表会膨胀；
//	· 事务持有锁，查询 API 可能被阻塞。
//
// 而 fetch 阶段天然可重试（只读、无副作用），根本不需要事务保护。
//
// # 自问（文档原题）：扫 2000 万区块，怎么并发又不被节点限流打死？
//
// 先说「并发」这半句。2000 万块按 1000 块/批 = 2 万批。限制吞吐的
// 不是 CPU（解析一条日志是微秒级），而是三个外部的稳态成本：
//
//  1. RPC 往返次数；
//  2. 节点侧的日志扫描量；
//  3. 单个事务的写入量。
//
// 所以并发的正确姿势是【按批次流水线化，而不是把批次拆成更多请求】：
//
//	· 拉区块头：一次批量 RPC（eth_getBlockByNumber 走 batch），
//	  1000 个头 ≈ 1~10 次往返，而不是 1000 次。
//	· 拉日志：eth_getLogs 天生接受区间，一个 ChunkSize（默认 200 块）
//	  一次请求就够；把它切成【几个 chunk 并发】而不是【每块一个请求】。
//	  切块是并发的单位，不是「每块一次请求」。
//	· 提交：串行。游标是单调推进的单一权威，并行提交只会带来游标乱序，
//	  然后需要 GREATEST 兜底 —— 复杂度全花在收拾自己造的问题上。
//
// 于是并发的形状是「每一批内部，N 个 worker 各拉一个 chunk」，
// 而批与批之间是串行的（一批 commit 完再打下一批的 fetch）——
// 这看起来浪费了重叠的机会，但收益是「游标永远只有一个在飞的值」，
// 不需要任何乱序提交的补救逻辑。想换吞吐可以调大 BatchSize，
// 那比引入流水线容易验证得多。
//
// 于是每一批的并发形状是「批内 N 个 worker 各拉一个 chunk」，
// 并发度 = N，请求总数 ≈ 2 万批 × (1 + 块数/ChunkSize) ≈ 2 万 × 6，
// 而不是 2000 万次。
//
// 再说「不被限流打死」这半句。限流来自三处，处理方式各不相同：
//
//  1. **节点/网关的 RPS 配额**：这是唯一真正会「打死」我们的东西。
//     唯一可靠的做法是【限流器 + 背压】：让并发 worker 共享一个令牌桶
//     （internal/rpc 已经做了全局 + 每端点两级限流），并且把 429 当成
//     可重试错误退避重试。绝不靠「把并发调小猜一个安全值」——
//     猜小了慢十倍，猜大了直接 429 雪崩。
//
//  2. **节点对 eth_getLogs 区间的上限**（很多托管节点限制 1k~10k 块或
//     响应体上限）：ChunkSize 必须可配，且遇到「区间过大」类错误时自动
//     二分重试（本包默认不做自动二分，因为它会掩盖配置问题；错误信息里
//     会明确提示调小 ChunkSize）。
//
//  3. **节点对「历史区块」的保留策略**：跟不上同步进度时 eth_getLogs
//     会返回 "missing trie node" / "header not found"。这类错误不可重试，
//     只能换归档节点（见 apperr.KindStateUnavailable）。
//
// 一句话总结：并发度控制同时在飞的 chunk 数（CPU/内存友好），
// 令牌桶控制每秒请求数（节点友好），两者必须分开可配，
// 因为它们约束的是不同的资源。
//
// # 重组与双游标（T6.3）
//
// 每个批次开始前做一次「游标所指的块还是不是当前链上的块」的检查
// （哈希比较，见 scanForReorg）。不一致就回滚到分叉点：
// 一个事务里删掉分叉点之上的 blocks/transfers，并把两个游标退回去，
// 然后从分叉点之后重扫。回滚深度有上限（默认 64），超限报错而不是删数据。
//
// 为什么不看「最新块」：链头一直在前进，最新块与库里的块永远不同，
// 用它判断等于每次都判定重组；而只比较高度，会把「同高度、不同内容」
// 的重组完全漏掉。哈希是身份，高度只是位置。
//
// # 自问（文档原题）：为什么「告警看确认位、报表看扫描位」是合理的分工？
//
// 两个游标的差别是【问责对象】，不是精度：
//
//	scanned_block    已经写进库的最高块。它回答「我有什么数据」。
//	confirmed_block  scanned_block 减 N（N ≈ finality 距离）。它回答「我敢为哪些数据负责」。
//
// 报表看扫描位：报表的价值在于完整。少一块就少一块的统计，
// 而一块被重组掉的数据在下一份报表里自然会被修正 —— 报表是快照，
// 不是承诺。用确认位做报表等于永远少 N 块，还得解释「为什么总数差一点」。
//
// 告警看确认位：告警是【对外承诺】。一条告警发出去就有人去行动
// （冻结、转账、打电话），撤回一条已经行动的告警代价极大；
// 而基于孤块发的告警 100% 是误报。落后 N 块换来的是「发出去的不会错」，
// 这是告警唯一重要的性质。
//
// 反过来分工就糟了：报表用确认位 → 永远不完整、还要维护两套口径；
// 告警用扫描位 → 每次小重组都发一批假告警再撤回，
// 运维会很快学会忽略告警（比误报更糟的后果）。
package indexer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"github.com/kiven/chain/vault/internal/apperr"
	"github.com/kiven/chain/vault/internal/chain"
	"github.com/kiven/chain/vault/internal/store"
)

// ============================================================
// 依赖接口
// ============================================================

// Source 是扫描器需要的链侧能力。
//
// 三个方法对应三件不同的事：高度（知道扫到哪）、区块头（时间戳 + 重组检测）、
// 区间日志（转账数据）。刻意不提供 Subscribe —— 索引器必须能重放过去，
// 推送式订阅给不了这个能力（见 internal/chain/eth/logs.go 文件头）。
type Source interface {
	// Head 返回当前链的最新区块高度。
	Head(ctx context.Context) (uint64, error)
	// BlockByNumber 读取指定高度的区块头。
	BlockByNumber(ctx context.Context, block uint64) (chain.Block, error)
	// Transfers 返回区间内符合筛选条件的转账。
	Transfers(ctx context.Context, q chain.TransferQuery) ([]chain.Transfer, error)
}

// BatchSource 是 Source 的【可选】增强：一次拉一段区块头。
//
// 为什么单独一个接口而不是塞进 Source：区块头的批量能力不是「索引器正确性」
// 的前提，而是「性能」的前提。把它做成必选会让所有 Source 实现
// （包括测试里的每个 fake）都得实现一个只为性能存在的方法。
//
// 有它的时候 fetchBlocks 走批量（1000 块 ≈ 10 次往返），
// 没有它时退化为逐块（1000 块 = 1000 次往返）。两者语义完全一致，
// 差别只在请求数 —— 而这正是「扫 2000 万块不被限流打死」的关键一半
// （另一半是 eth_getLogs 的区间拉取）。
type BatchSource interface {
	Source
	// BlocksByNumber 返回 [from, to] 全部区块头，与区间一一对应。
	BlocksByNumber(ctx context.Context, from, to uint64) ([]chain.Block, error)
}

// CursorStore 是扫描器需要的存储能力。
//
// 只有四个方法，其中 ApplyBatch 与 RollbackTo 是仅有的两个写入口 ——
// 这就是「同事务」在类型层面的强制：扫描器根本没有「单独写游标」的函数可调。
type CursorStore interface {
	// LoadCursor 读取游标。行不存在时返回 Exists=false 与 nil error。
	LoadCursor(ctx context.Context, shard string) (store.Cursor, error)
	// HasBlock 报告 blocks 里是否存在指定高度的区块。
	//
	// 只用于启动自检：游标与数据必须互相印证（见 ErrCursorWithoutData）。
	HasBlock(ctx context.Context, number uint64) (bool, error)
	// BlockHash 返回库里某高度区块的哈希（T6.3 重组检测）。
	// 第二个返回值为 false 表示库里没有该行。
	BlockHash(ctx context.Context, number uint64) (chain.Hash, bool, error)
	// ApplyBatch 在一个事务里写数据并推进游标。
	ApplyBatch(ctx context.Context, b store.Batch) error
	// RollbackTo 在一个事务里删掉 forkPoint 之上的数据并把游标退回去（T6.3）。
	RollbackTo(ctx context.Context, shard string, forkPoint uint64) (store.RollbackResult, error)
}

// ============================================================
// 配置
// ============================================================

// 默认值。
const (
	// DefaultBatchSize 是默认批次大小（蓝图要求：每 1000 块一批）。
	DefaultBatchSize = 1000

	// DefaultChunkSize 是一次 eth_getLogs 请求覆盖的块数。
	//
	// 200 是托管节点的常见安全区（响应体与执行时间都在上限内）。
	// ChunkSize 与 BatchSize 的关系决定每批的请求数：
	// BatchSize=1000 / ChunkSize=200 = 每批 5 个日志请求，可被 Concurrency 并行，
	// 但不会超过 5 —— 「批次大小」和「并发度」是两件事，别混用同一个旋钮。
	DefaultChunkSize = 200

	// DefaultConcurrency 是同时在飞的 chunk 数。
	DefaultConcurrency = 4

	// DefaultMaxRollbackDepth 是单次重组回滚的深度上限（T6.3）。
	//
	// 64 块 ≈ 以太坊 PoS 的 finality 距离量级，也是「正常重组」与
	// 「库被人换掉了」的分界线：超过 64 的「重组」更可能是换了条链、
	// 换了节点、或者库里的数据根本不是这条链的。
	// 没有上限时一次误判就能删掉半张表。
	DefaultMaxRollbackDepth = 64
)

// Config 是扫描器配置。零值全部回退到默认值。
type Config struct {
	// Shard 是游标分片名，默认 store.DefaultShard。
	Shard string

	// StartBlock 是空库时的起始块高。
	//
	// 只在 scan_cursor 里没有该 shard 的行时生效。整链索引填 0；
	// 只想索引最近的转账，就填一个靠后的高度（省掉几百万块的重复历史扫描）。
	StartBlock uint64

	// BatchSize 是每一批的块数（每批一个事务）。默认 1000。
	//
	// 调大的收益：事务数变少、提交开销摊薄、游标推进次数变少。
	// 调大的代价：单事务持有的行锁时间变长；崩溃时的「重扫窗口」变长
	// （虽然不丢不重，但要重做的活更多）。
	BatchSize uint64

	// ChunkSize 是一次 eth_getLogs 覆盖的块数。默认 200。
	ChunkSize uint64

	// Concurrency 是每批内并发的 chunk 数。默认 4。
	Concurrency int

	// ConfirmedLag 是 confirmed_block 落后于 scanned_block 的块数（T6.3 双游标）。
	//
	// 默认 0（不落后）：这样 T6.2 的「游标 == 链头」断言仍然成立，
	// 而 confirmed_block 也仍然被真正写入（等于 scanned_block），
	// 双游标不是摆设。生产环境应当填一个接近 finality 距离的值（如 64）：
	//
	//	scanned_block    = 已入库的最高块   → 报表、对账、数据完整性
	//	confirmed_block  = 已确认的最高块   → 告警、对外承诺、已到账判定
	//
	// 理由见 scanForReorg 的注释与文件头自问。
	ConfirmedLag uint64

	// MaxRollbackDepth 是单次重组回滚允许的最大深度，默认 64。
	//
	// 分叉点比这更深时扫描器不会回滚，而是返回 ErrReorgTooDeep：
	// 深到这种程度多半不是重组，而是「连错了链 / 库是别的链的数据」，
	// 自动删数据只会把错误变成不可恢复的损失。
	MaxRollbackDepth uint64

	// Filter 是转账筛选条件（代币列表、最小金额等）。
	// FromBlock / ToBlock 由扫描器自己按区间填，调用方填了也会被覆盖。
	Filter chain.TransferQuery

	// Logger 可选。
	Logger *slog.Logger

	// MaxBatches 限制单次 Run 处理的批次数（0 = 不限制）。
	//
	// 生产用 0（一直追到链头）；测试用它让 Run 在有限步数后返回，
	// 从而能断言「推进到哪里停下」。
	MaxBatches int
}

// 构造函数把零值补成默认值，避免调用点到处写 withDefaults。
func (c Config) withDefaults() Config {
	if c.Shard == "" {
		c.Shard = store.DefaultShard
	}
	if c.BatchSize == 0 {
		c.BatchSize = DefaultBatchSize
	}
	if c.ChunkSize == 0 {
		c.ChunkSize = DefaultChunkSize
	}
	if c.Concurrency <= 0 {
		c.Concurrency = DefaultConcurrency
	}
	if c.MaxRollbackDepth == 0 {
		c.MaxRollbackDepth = DefaultMaxRollbackDepth
	}
	// 并发不起过批内 chunk 数是没有意义的：多出来的 worker 无事可做。
	if chunks := max(c.BatchSize/c.ChunkSize, 1); uint64(c.Concurrency) > chunks {
		c.Concurrency = int(chunks)
	}
	return c
}

// ============================================================
// 扫描器
// ============================================================

// Stats 是一次 / 累计扫描的统计（用于日志与指标）。
type Stats struct {
	// Batches 是成功提交的批次数。
	Batches int64
	// Blocks 是成功入库的区块数（含无转账的块）。
	Blocks int64
	// Transfers 是拉到的转账条数（含被唯一约束忽略的重复）。
	Transfers int64
	// LastScanned 是最近一批的结束块高。
	LastScanned uint64
	// Reorgs 是检测并处理成功的重组次数。
	Reorgs int64
	// RolledBackBlocks 是被回滚删掉的区块行数（累计）。
	RolledBackBlocks int64
}

// Scanner 是区块扫描器。零值不可用，用 New。
//
// 并发安全：Run 自身不应被并发调用（同一 shard 的游标是单一权威）；
// Stats 读取可以在 Run 期间进行。
type Scanner struct {
	src   Source
	dst   CursorStore
	cfg   Config
	log   *slog.Logger
	stats Stats
	mu    sync.Mutex
}

// New 创建扫描器。
func New(src Source, dst CursorStore, cfg Config) *Scanner {
	cfg = cfg.withDefaults()
	return &Scanner{src: src, dst: dst, cfg: cfg, log: cfg.Logger}
}

// Config 返回生效配置（已填默认值）。
func (s *Scanner) Config() Config { return s.cfg }

// Stats 返回统计快照。
func (s *Scanner) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stats
}

// ============================================================
// 错误
// ============================================================

var (
	// ErrNilSource 表示没有注入链侧实现。
	ErrNilSource = errors.New("indexer: source is nil")
	// ErrNilStore 表示没有注入存储实现。
	ErrNilStore = errors.New("indexer: cursor store is nil")

	// ErrChainDiscontinuity 表示批次内区块的 parent_hash 对不上。
	//
	// 批次内部的不连续是「节点回了一批不自洽的数据」或「区间取错」，
	// 不属于重组（重组发生在批次之间），所以它仍然直接报错。
	// 批次之间与分叉点的检测在 scanForReorg，那里的处理是回滚重扫。
	ErrChainDiscontinuity = errors.New("indexer: block chain discontinuity")

	// ErrMissingBlock 表示日志引用了本批次没有拉到的区块。
	//
	// 正常不会发生（区间与块一一对应）。出现它说明节点对 eth_getLogs
	// 的区间语义处理有偏差 —— 这类数据必须拒绝，因为 transfers.block_number
	// 会指向一个不存在的 blocks 行。
	ErrMissingBlock = errors.New("indexer: log references block outside fetched set")

	// ErrCursorWithoutData 表示游标声称扫到 N，但 blocks 里没有第 N 块。
	//
	// 触发场景：有人单独 TRUNCATE 了 blocks / transfers 却没动 scan_cursor。
	// 这时索引器会从 N+1 继续扫，0..N 的数据【永远补不回来】，
	// 而且全程没有任何报错 —— 是最坏的一类故障（静默丢数据）。
	//
	// 所以启动时显式自检并拒绝启动：宁可让人跑一句 reset，也不要跑一个
	// 看起来健康但数据残缺的索引器。修复方式二选一：
	//   重置游标：DELETE FROM scan_cursor WHERE shard = '...'
	//   或连数据一起清：TRUNCATE transfers, blocks, scan_cursor
	ErrCursorWithoutData = errors.New("indexer: cursor points past existing data")

	// ErrReorgTooDeep 表示检测到的分叉点比 MaxRollbackDepth 更深。
	//
	// 这时【不】自动回滚：深到这种程度多半不是重组，而是换了链 / 换了节点 /
	// 库里的数据根本不是这条链的。自动删数据会把「配置错误」变成
	// 「不可恢复的数据损失」。正确动作是人工确认后用 RollbackTo 显式重置。
	ErrReorgTooDeep = errors.New("indexer: reorg deeper than max rollback depth")
)

// ============================================================
// 扫描主循环
// ============================================================

// Run 一直扫到链头（或 MaxBatches 用尽），把 ctx 取消视为正常退出。
//
// 三种终止情形都返回 nil：链头已追平、ctx 被取消、MaxBatches 用尽。
// 返回非 nil 表示需要人工介入（节点不可用、DB 写入失败、链不连续）。
func (s *Scanner) Run(ctx context.Context) error {
	if err := s.validate(); err != nil {
		return err
	}
	if err := s.checkCursor(ctx); err != nil {
		return err
	}

	batches := 0
	for {
		if err := ctx.Err(); err != nil {
			return nil // 人主动取消：不是错误。
		}
		if s.cfg.MaxBatches > 0 && batches >= s.cfg.MaxBatches {
			return nil
		}

		advanced, next, err := s.ScanBatch(ctx)
		if err != nil {
			return err
		}
		if !advanced {
			// 没有新块可扫：追平链头。
			return nil
		}
		batches++
		s.logInfo("indexer: batch committed",
			"next_block", next,
			"batches", s.Stats().Batches,
		)
	}
}

// checkCursor 启动自检：游标与数据必须互相印证。
//
// 检查的是「游标说扫到 N，那么第 N 块必须在库里」。这条不变量在同事务下
// 永远成立；一旦不成立，说明有人绕过索引器改过库（单独 TRUNCATE 了
// tables 而没重置游标）。这种情况下继续跑会静默跳过 0..N ——
// 数据永远补不回来，而且索引器看起来完全健康（日志正常、指标正常）。
//
// 只在启动时查一次：每批都查是多一次往返，而这条不变量只可能在
// 「两次运行之间」被破坏。
func (s *Scanner) checkCursor(ctx context.Context) error {
	cursor, err := s.dst.LoadCursor(ctx, s.cfg.Shard)
	if err != nil {
		return err
	}
	if !cursor.Exists {
		// 没有游标行 = 全新起点，无需校验。
		return nil
	}
	ok, err := s.dst.HasBlock(ctx, cursor.ScannedBlock)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("%w: shard=%q scanned_block=%d has no block row; "+
			"reset via DELETE FROM scan_cursor WHERE shard='%s' or TRUNCATE transfers, blocks, scan_cursor",
			ErrCursorWithoutData, s.cfg.Shard, cursor.ScannedBlock, s.cfg.Shard)
	}
	return nil
}

// ScanBatch 扫描并提交一个批次。
//
// 返回的 advanced=false 表示「链头还没超过游标」，即已追平。
// next 是下一批的起始块高（已追平时等于当前游标 + 1）。
//
// 这个方法是公开的，因为「一次扫描」是运维脚本、测试和 API 健康检查
// 都需要的最小单位；把循环拆成「每次一批」也让崩溃恢复的语义可以逐批观察。
func (s *Scanner) ScanBatch(ctx context.Context) (advanced bool, next uint64, err error) {
	if err := s.validate(); err != nil {
		return false, 0, err
	}

	cursor, err := s.dst.LoadCursor(ctx, s.cfg.Shard)
	if err != nil {
		return false, 0, err
	}

	head, err := s.src.Head(ctx)
	if err != nil {
		return false, 0, fmt.Errorf("indexer: head: %w", err)
	}

	// 重组检测（T6.3）必须在「决定从哪开始」之前：
	// 游标本身可能在撒谎（它指向的块已经不是当前链上的块了），
	// 先相信游标再检测，就会先扫一段错的区间再回头。
	//
	// 只在已有游标时检测：空库没有「我们扫过的链」可比。
	if cursor.Exists {
		rolled, err := s.scanForReorg(ctx, cursor, head)
		if err != nil {
			return false, 0, err
		}
		if rolled {
			// 回滚已经改了库里的游标：重新读，从分叉点之后重扫。
			// 不复用上面的 cursor，是为了让「游标只有一个权威来源（数据库）」
			// 这条不变量在代码里也成立，而不是靠内存里的副本。
			cursor, err = s.dst.LoadCursor(ctx, s.cfg.Shard)
			if err != nil {
				return false, 0, err
			}
		}
	}

	from := cursor.ScannedBlock + 1
	if !cursor.Exists {
		// 还没有游标行 = 这个分片从没扫过任何东西。起点是 StartBlock，
		// 而不是 ScannedBlock+1（后者是 1，会静默跳过创世块区间）。
		//
		// 注意这里【不】预建游标行：预建要么得存 StartBlock-1（0 时下溢），
		// 要么得把 0 当成"已扫到创世块"（语义错）。让第一批发完
		// ApplyBatch 里的 upsert 顺手建行，两种歧义都不存在。
		from = s.cfg.StartBlock
	}

	if from > head {
		return false, from, nil
	}

	to := from + s.cfg.BatchSize - 1
	if to > head {
		to = head
	}
	// 防溢出：from + BatchSize - 1 在 from 接近 MaxUint64 时会绕回。
	if to < from {
		to = head
	}

	blocks, transfers, err := s.fetch(ctx, from, to)
	if err != nil {
		return false, from, err
	}

	confirmed := s.confirmedFor(to)
	batch := store.Batch{
		Shard:          s.cfg.Shard,
		Blocks:         blocks,
		Transfers:      transfers,
		ScannedBlock:   to,
		ConfirmedBlock: confirmed,
	}
	if err := s.dst.ApplyBatch(ctx, batch); err != nil {
		// 关键性质：失败时【没有推进游标】。store.ApplyBatch 是单事务，
		// 这里不需要任何补偿逻辑 —— 也就没有任何补偿逻辑出错的可能。
		return false, from, fmt.Errorf("indexer: apply batch [%d..%d]: %w", from, to, err)
	}

	s.addStats(1, int64(len(blocks)), int64(countTransfers(transfers)), to)
	return true, to + 1, nil
}

// confirmedFor 计算确认游标：落后 ConfirmedLag 块，且不低于 0。
func (s *Scanner) confirmedFor(scanned uint64) uint64 {
	if s.cfg.ConfirmedLag == 0 {
		return scanned
	}
	if scanned < s.cfg.ConfirmedLag {
		return 0
	}
	return scanned - s.cfg.ConfirmedLag
}

// ============================================================
// 重组处理（T6.3）
// ============================================================

// scanForReorg 检查游标所指的区块是否仍在当前链上，必要时回滚到分叉点。
//
// 返回 rolled=true 表示发生了回滚（调用方应重新读游标再扫描）。
//
// # 怎么判定「重组了」
//
// 唯一可靠的判据是哈希：读取库里的最高块 N（blocks.hash），
// 再向节点要同高度的区块头，比较两者的 hash。
//
//   - 相等   → 没有重组（至少 N 这一块没变）。
//   - 不等   → N 已经被替换，向后回溯，找到第一个哈希仍然一致的高度 F。
//   - 节点在 N 上返回「区块不存在」→ 链比库短（最常见于 dev 链被 reset /
//     debug_setHead 回退），同样按「N 已被替换」处理。
//
// 为什么不看「最新块」：链头一直在前进，最新块与库里的块永远不同，
// 用「最新块」判断等于每次都判定重组；而只看高度（scanned >= head）
// 会把「同高度但内容不同」的重组完全漏掉。哈希才是身份，高度只是位置。
//
// # 为什么不检查 parent_hash 链，而是逐高度比 hash
//
// 等价但更省：parent_hash 匹配只能说明「相邻两块相接」，而逐高度比 hash
// 一旦在 F 处相等，就说明 F 及其以下整段都相同（同一高度同一哈希即同一块，
// 它的祖先也就必然相同）。所以回溯到第一个相等的块就可以停下。
//
// # 分叉点的边界
//
// 回溯到 from 之前就停了（库里从 StartBlock 开始，StartBlock-1 没有行）。
// 这时分叉点取 0 会让「回滚」删掉整个库 —— 所以分叉点至少是
// 「库里最低的那一块 - 1」，实现上从 N 向下找，遇到没有行的块就把
// 它作为分叉点（它的上一行也不存在，删它之上不会有越界删除）。
func (s *Scanner) scanForReorg(ctx context.Context, cursor store.Cursor, head uint64) (rolled bool, err error) {
	tip := cursor.ScannedBlock
	if !cursor.Exists {
		return false, nil
	}

	// 快速路径：库里最高块的哈希与节点一致 → 没有重组，一次 RPC 都不用多发。
	// （节点头部读取本身就是一次 RPC，无法避免。）
	onChain, _, err := s.dst.BlockHash(ctx, tip)
	if err != nil {
		return false, err
	}
	blk, headErr := s.src.BlockByNumber(ctx, tip)
	if headErr == nil && onChain == blk.Hash.Normalized() {
		return false, nil
	}
	if headErr != nil && isNodeFailure(headErr) {
		// 节点故障不是重组：真正的重组表现为「块被换掉 / 不存在」，
		// 而不是「节点暂时答不上来」。把它当成重组会触发一次没有依据的回滚，
		// 所以这里原样返回错误，让调用方退避重试。
		return false, fmt.Errorf("indexer: reorg check at %d: %w", tip, headErr)
	}

	// 链比库短（节点已回退到 head < tip）：tip 之上全都是孤块。
	// 回溯的上界从 tip 收紧到 head，避免为已知不存在的块逐个发请求。
	top := tip
	if headErr != nil && head < top {
		top = head
	}

	// 回溯：从 top 向下，找到第一个「库里与节点一致」的高度。
	forkPoint := uint64(0)
	found := false
	for n := top; ; n-- {
		stored, ok, err := s.dst.BlockHash(ctx, n)
		if err != nil {
			return false, err
		}
		if !ok {
			// 库里没有这一行：分叉点是它的下方。
			forkPoint = n
			found = true
			break
		}
		blk, err := s.src.BlockByNumber(ctx, n)
		if err != nil {
			// 节点上没有这一块（被回退掉了）或节点故障：
			// 都按「这一块已不在链上」处理，继续向下找。
			if n == 0 {
				break
			}
			continue
		}
		if stored == blk.Hash.Normalized() {
			forkPoint = n
			found = true
			break
		}
		if n == 0 {
			break
		}
	}
	if !found {
		// 连创世块都对不上：这不是「重组」，是库与链根本不是一条链。
		return false, fmt.Errorf("%w: no common ancestor up to genesis", ErrReorgTooDeep)
	}

	// 分叉点就在游标处 → 最高块没变（刚才的快速路径已经覆盖），到这里说明
	// 至少有一块被替换。回滚深度 = tip - forkPoint。
	depth := tip - forkPoint
	if depth == 0 {
		return false, nil
	}
	if depth > s.cfg.MaxRollbackDepth {
		return false, fmt.Errorf("%w: fork point %d is %d blocks below scanned %d (max %d)",
			ErrReorgTooDeep, forkPoint, depth, tip, s.cfg.MaxRollbackDepth)
	}

	res, err := s.dst.RollbackTo(ctx, s.cfg.Shard, forkPoint)
	if err != nil {
		return false, err
	}

	s.addReorgStats(int64(res.Blocks))
	s.logInfo("indexer: reorg rolled back",
		"fork_point", forkPoint,
		"rolled_back_blocks", res.Blocks,
		"rolled_back_transfers", res.Transfers,
		"scanned_before", tip,
		"scanned_after", res.Scanned,
		"confirmed_after", res.Confirmed,
		"rescan_from", forkPoint+1,
		"rescan_to", tip,
	)
	return true, nil
}

// ============================================================
// 拉取阶段（事务之外）
// ============================================================

// validate 检查依赖。
func (s *Scanner) validate() error {
	if s == nil || s.src == nil {
		return ErrNilSource
	}
	if s.dst == nil {
		return ErrNilStore
	}
	return nil
}

// fetch 拉取 [from, to] 的区块头与日志，并完成解析与归属校验。
//
// 并发形状：区块头走独立的并发 worker，日志按 chunk 切分走独立的并发 worker。
// 两个阶段都只读、可重试、无副作用，所以可以放心地跑在事务之外。
//
// 返回值：按高度升序的区块头、按高度分组的转账。
func (s *Scanner) fetch(ctx context.Context, from, to uint64) ([]chain.Block, map[uint64][]chain.Transfer, error) {
	blocks, err := s.fetchBlocks(ctx, from, to)
	if err != nil {
		return nil, nil, err
	}
	if err := checkContinuity(blocks); err != nil {
		return nil, nil, err
	}

	transfers, err := s.fetchTransfers(ctx, from, to)
	if err != nil {
		return nil, nil, err
	}

	// 归属校验：每条日志的块高必须在本次拉到的区块头集合里。
	// 没有对应区块头就无法满足 transfers.block_number 的外键，
	// 也无法给出 ts —— 提前拒绝比让事务在外键上失败更好定位。
	known := make(map[uint64]struct{}, len(blocks))
	for _, b := range blocks {
		known[b.Number] = struct{}{}
	}
	for block := range transfers {
		if _, ok := known[block]; !ok {
			return nil, nil, fmt.Errorf("%w: block %d", ErrMissingBlock, block)
		}
	}
	return blocks, transfers, nil
}

// fetchBlocks 拉取区间内的所有区块头。
//
// 有批量能力时一次批量往返拿完（BlocksByNumber 内部按批次大小切分）；
// 没有时按 chunk 并发逐块读 —— 两条路径的返回值完全一致，
// 差别只在请求数与并发形状。
func (s *Scanner) fetchBlocks(ctx context.Context, from, to uint64) ([]chain.Block, error) {
	if bs, ok := s.src.(BatchSource); ok {
		blocks, err := bs.BlocksByNumber(ctx, from, to)
		if err != nil {
			return nil, fmt.Errorf("indexer: blocks [%d..%d]: %w", from, to, err)
		}
		if uint64(len(blocks)) != to-from+1 {
			return nil, fmt.Errorf("indexer: blocks [%d..%d]: got %d headers",
				from, to, len(blocks))
		}
		return blocks, nil
	}

	count := int(to - from + 1)
	out := make([]chain.Block, count)

	// 并发单位是「一段连续块」，不是「一块一个 goroutine」：
	// 2000 万块逐块起 goroutine 会把调度器打爆，而且对节点来说
	// 每块一次请求正是要避免的模式（见文件头自问）。
	step := int(s.cfg.ChunkSize)
	if step < 1 {
		step = 1
	}

	return out, eachChunk(ctx, count, step, s.cfg.Concurrency, func(ctx context.Context, lo, hi int) error {
		for i := lo; i < hi; i++ {
			n := from + uint64(i)
			blk, err := s.src.BlockByNumber(ctx, n)
			if err != nil {
				return fmt.Errorf("indexer: block %d: %w", n, err)
			}
			out[i] = blk
		}
		return nil
	})
}

// fetchTransfers 并发拉取区间内的日志，并按块高分组。
//
// 每个 chunk 一次 eth_getLogs（区间拉取），chunk 之间并发。
// 这是「并发」的唯一含义所在 —— 不是「每块一次请求再并发」。
func (s *Scanner) fetchTransfers(ctx context.Context, from, to uint64) (map[uint64][]chain.Transfer, error) {
	count := int(to - from + 1)
	perChunk := make([]map[uint64][]chain.Transfer, (count+int(s.cfg.ChunkSize)-1)/int(s.cfg.ChunkSize))

	step := int(s.cfg.ChunkSize)
	if step < 1 {
		step = 1
	}

	err := eachChunk(ctx, count, step, s.cfg.Concurrency, func(ctx context.Context, lo, hi int) error {
		q := s.cfg.Filter
		q.FromBlock = from + uint64(lo)
		q.ToBlock = from + uint64(hi-1)

		list, err := s.src.Transfers(ctx, q)
		if err != nil {
			return fmt.Errorf("indexer: transfers [%d..%d]: %w", q.FromBlock, q.ToBlock, err)
		}

		grouped := make(map[uint64][]chain.Transfer)
		for _, t := range list {
			if t.Block < q.FromBlock || t.Block > q.ToBlock {
				// 节点返回了区间之外的日志：拒绝，不猜测。
				return fmt.Errorf("indexer: log block %d outside [%d..%d]",
					t.Block, q.FromBlock, q.ToBlock)
			}
			grouped[t.Block] = append(grouped[t.Block], t)
		}
		perChunk[lo/step] = grouped
		return nil
	})
	if err != nil {
		return nil, err
	}

	merged := make(map[uint64][]chain.Transfer)
	for _, g := range perChunk {
		for block, list := range g {
			merged[block] = append(merged[block], list...)
		}
	}
	return merged, nil
}

// eachChunk 把 [0, count) 切成大小为 step 的区间，用 limit 个 worker 并发执行。
//
// 手写而不是直接上 errgroup：errgroup 的 SetLimit 也够用，但这里需要在
// 第一个错误后【不再启动新任务】并尽快返回，同时不泄漏已启动的 goroutine。
// 这段逻辑只有二十行，写清楚了比多一个依赖更好读。
//
// 语义细节：任一 worker 出错 → 取消其余 worker → 返回第一个错误。
// 读阶段失败没有任何副作用需要撤销，所以「第一个错误」就够了。
func eachChunk(ctx context.Context, count, step, limit int, fn func(ctx context.Context, lo, hi int) error) error {
	if count <= 0 {
		return nil
	}
	if step < 1 {
		step = 1
	}
	if limit < 1 {
		limit = 1
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	type job struct{ lo, hi int }
	jobs := make(chan job)
	var (
		wg     sync.WaitGroup
		mu     sync.Mutex
		firstE error
	)

	// 收集错误并取消其余 worker。只保留第一个错误：
	// 后续错误通常是第一批失败的连锁反应，报出来只会淹没根因。
	recordErr := func(err error) {
		mu.Lock()
		if firstE == nil {
			firstE = err
			cancel()
		}
		mu.Unlock()
	}

	workers := limit
	if workers > (count+step-1)/step {
		workers = (count + step - 1) / step
	}
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for j := range jobs {
				if err := fn(ctx, j.lo, j.hi); err != nil {
					recordErr(err)
					return
				}
			}
		}()
	}

	// 生产者：ctx 取消后立刻停止投喂，避免 worker 全部退出后阻塞在这里。
	feedDone := make(chan struct{})
	go func() {
		defer close(feedDone)
		defer close(jobs)
		for lo := 0; lo < count; lo += step {
			hi := lo + step
			if hi > count {
				hi = count
			}
			select {
			case jobs <- job{lo: lo, hi: hi}:
			case <-ctx.Done():
				return
			}
		}
	}()

	wg.Wait()
	<-feedDone

	mu.Lock()
	defer mu.Unlock()
	if firstE != nil {
		return firstE
	}
	return ctx.Err()
}

// checkContinuity 校验批次内区块首尾相接（parent_hash 链）。
//
// 只校验批次内部：批次的第一块没有父块可比，它的连续性由上一批的
// 最后一块保证 —— 那需要把「上一批最后一块的哈希」也持久化，
// 属于 T6.3 的重组检测范围。这里做批次内校验，能立刻抓出
// 「节点回了一批不自洽的数据」「区间取错」这类 bug。
func checkContinuity(blocks []chain.Block) error {
	for i := 1; i < len(blocks); i++ {
		prev, cur := blocks[i-1], blocks[i]
		if cur.Number != prev.Number+1 {
			return fmt.Errorf("%w: block %d follows %d", ErrChainDiscontinuity, cur.Number, prev.Number)
		}
		if cur.ParentHash.Normalized() != prev.Hash.Normalized() {
			return fmt.Errorf("%w: block %d parent %s != block %d hash %s",
				ErrChainDiscontinuity, cur.Number, cur.ParentHash, prev.Number, prev.Hash)
		}
	}
	return nil
}

// ============================================================
// 内部小工具
// ============================================================

// countTransfers 统计分组的转账条数。
func countTransfers(m map[uint64][]chain.Transfer) int {
	n := 0
	for _, list := range m {
		n += len(list)
	}
	return n
}

// addStats 累加统计（并发安全）。
func (s *Scanner) addStats(batches, blocks, transfers int64, lastScanned uint64) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stats.Batches += batches
	s.stats.Blocks += blocks
	s.stats.Transfers += transfers
	if lastScanned > s.stats.LastScanned {
		s.stats.LastScanned = lastScanned
	}
}

// isNodeFailure 判断区块头读取错误是不是「节点/网络暂时不可用」。
//
// 这与「块不存在」必须分开：后者是重组的证据，前者不是。
// 分类走 apperr（仓库里唯一允许看错误文本的地方），本函数只看分类结果。
func isNodeFailure(err error) bool {
	kind, ok := apperr.KindOf(err)
	if !ok {
		return false
	}
	return kind == apperr.KindNodeUnavailable
}

// addReorgStats 累加重组统计（并发安全）。
func (s *Scanner) addReorgStats(rolledBackBlocks int64) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stats.Reorgs++
	s.stats.RolledBackBlocks += rolledBackBlocks
}

func (s *Scanner) logInfo(msg string, args ...any) {
	if s.log != nil {
		s.log.Info(msg, args...)
	}
}
